"""Two-stage collection pipeline supporting keyword search, keyword-free date browsing, and parallel multi-keyword runs."""

from __future__ import annotations

import datetime as dt
import logging
import math
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Iterable

from .checkpoint import CheckpointManager, CheckpointState
from .client import (
    BlockedOrCaptchaError,
    CollectionCancelledError,
    NaverNewsLibraryClient,
    NewsLibraryError,
    SharedRateLimiter,
)
from .constants import (
    AD_ENTITY_TYPES,
    AD_SECTION_CODE,
    OFFICE_FOUNDING_DATES,
    OFFICES,
)
from .normalizer import normalize_article_record
from .storage import append_jsonl, export_csv_from_jsonl, export_parquet_from_jsonl

logger = logging.getLogger(__name__)


def is_ad_item(item: dict[str, Any]) -> bool:
    """Return True if a search/list article entry is classified as an advertisement."""
    entity_type = str(item.get("entityType") or "")
    if entity_type in AD_ENTITY_TYPES:
        return True
    sec_obj = item.get("sections")
    if isinstance(sec_obj, dict):
        secs = sec_obj.get("section") or []
        if isinstance(secs, str):
            secs = [secs]
        if AD_SECTION_CODE in [str(s) for s in secs]:
            return True
    return False


def _iter_dates(
    start_date: str,
    end_date: str,
    sample_days: Iterable[int] = (),
) -> list[str]:
    cur = dt.date.fromisoformat(start_date)
    end = dt.date.fromisoformat(end_date)
    allowed = {int(d) for d in sample_days if 1 <= int(d) <= 31}
    days: list[str] = []
    while cur <= end:
        if not allowed or cur.day in allowed:
            days.append(cur.isoformat())
        cur += dt.timedelta(days=1)
    return days


@dataclass
class CollectionConfig:
    keyword: str
    start_date: str
    end_date: str
    mode: str = "keyword"  # "keyword" or "date"
    sample_days: tuple[int, ...] = ()
    office_id: str = ""
    section_id: str = ""
    sort: str = "relevance"
    page_size: int = 20
    max_articles: int | None = None
    max_pages: int | None = None
    min_delay: float = 1.0
    max_delay: float = 2.5
    exclude_ads: bool = True
    normalize_unicode: bool = False
    output_dir: Path = Path("output")
    job_name: str = "articles"
    formats: tuple[str, ...] = ("jsonl", "csv")
    resume: bool = False
    retry_failed: bool = True


@dataclass
class CollectionSummary:
    job_name: str
    keyword: str
    mode: str
    total_matched: int
    discovered_count: int
    collected_count: int
    failed_count: int
    interrupted: bool
    output_files: list[Path]


class NewsCollectionPipeline:
    """Orchestrates discovery (keyword or date-by-date), detail OCR extraction, checkpointing, and export."""

    def __init__(
        self,
        config: CollectionConfig,
        client: NaverNewsLibraryClient | None = None,
        *,
        stop_event: threading.Event | None = None,
        rate_limiter: SharedRateLimiter | None = None,
        progress_callback: Callable[[dict[str, Any]], None] | None = None,
    ) -> None:
        self.config = config
        self.stop_event = stop_event
        self.progress_callback = progress_callback
        self.client = client or NaverNewsLibraryClient(
            min_delay=config.min_delay,
            max_delay=config.max_delay,
            stop_event=stop_event,
            rate_limiter=rate_limiter,
        )
        self.config.output_dir.mkdir(parents=True, exist_ok=True)
        self.jsonl_path = self.config.output_dir / f"{self.config.job_name}.jsonl"
        self.csv_path = self.config.output_dir / f"{self.config.job_name}.csv"
        self.parquet_path = self.config.output_dir / f"{self.config.job_name}.parquet"
        self.checkpoint_path = (
            self.config.output_dir / f"{self.config.job_name}.checkpoint.json"
        )
        self.ckpt_mgr = CheckpointManager(self.checkpoint_path)

    def _emit_progress(self, stage: str, state: CheckpointState, **extra: Any) -> None:
        if self.progress_callback is None:
            return
        payload: dict[str, Any] = {
            "job_name": self.config.job_name,
            "keyword": self.config.keyword,
            "mode": self.config.mode,
            "stage": stage,
            "total_matched": state.total_count,
            "discovered": len(state.discovered_ids),
            "collected": len(state.collected_ids),
            "failed": len(state.failed_ids),
        }
        payload.update(extra)
        try:
            self.progress_callback(payload)
        except Exception:
            logger.debug("progress_callback 예외 무시", exc_info=True)

    def _check_cancelled(self) -> None:
        if self.stop_event is not None and self.stop_event.is_set():
            raise CollectionCancelledError("사용자가 수집을 중단했습니다.")

    def _query_signature(self) -> dict[str, Any]:
        return {
            "mode": self.config.mode,
            "keyword": self.config.keyword,
            "start_date": self.config.start_date,
            "end_date": self.config.end_date,
            "sample_days": list(self.config.sample_days),
            "office_id": self.config.office_id,
            "section_id": self.config.section_id,
            "sort": self.config.sort,
            "exclude_ads": self.config.exclude_ads,
        }

    def _init_state(self) -> CheckpointState:
        sig = self._query_signature()
        if self.config.resume and self.ckpt_mgr.exists():
            state = self.ckpt_mgr.load()
            if state.query and state.query != sig:
                logger.warning(
                    "[%s] 체크포인트의 검색 조건과 현재 조건이 다릅니다. 체크포인트 기준으로 이어받습니다.",
                    self.config.job_name,
                )
            logger.info(
                "[%s] 체크포인트 복원 완료: 탐색 %d건, 수집 %d건, 실패 %d건",
                self.config.job_name,
                len(state.discovered_ids),
                len(state.collected_ids),
                len(state.failed_ids),
            )
            return state

        if self.jsonl_path.exists() and not self.config.resume:
            self.jsonl_path.unlink()
        state = CheckpointState(query=sig)
        self.ckpt_mgr.save(state)
        return state

    def _stage1_discover_by_keyword(self, state: CheckpointState) -> None:
        """Stage 1 (keyword mode): Paginate /api/search/article/json to gather article IDs."""
        if state.search_completed:
            logger.info(
                "[%s][1단계] 기사 ID 목록 탐색 이미 완료됨 (%d건).",
                self.config.job_name,
                len(state.discovered_ids),
            )
            return

        page = state.last_completed_page + 1

        while True:
            self._check_cancelled()
            if self.config.max_pages is not None and page > self.config.max_pages:
                logger.info(
                    "[%s][1단계] 최대 페이지 제한(%d) 도달 — 탐색 종료",
                    self.config.job_name,
                    self.config.max_pages,
                )
                state.search_completed = True
                self.ckpt_mgr.save(state)
                break

            if (
                self.config.max_articles is not None
                and len(state.discovered_ids) >= self.config.max_articles
            ):
                state.search_completed = True
                self.ckpt_mgr.save(state)
                break

            logger.info(
                "[%s][1단계] 검색 페이지 %d 조회 중... (키워드=%r, 기간=%s~%s)",
                self.config.job_name,
                page,
                self.config.keyword,
                self.config.start_date,
                self.config.end_date,
            )
            res = self.client.search_articles(
                keyword=self.config.keyword,
                start_date=self.config.start_date,
                end_date=self.config.end_date,
                page=page,
                page_size=self.config.page_size,
                office_id=self.config.office_id,
                section_id=self.config.section_id,
                sort=self.config.sort,
            )

            total_count = res["total_count"]
            state.total_count = total_count
            articles = res["articles"]

            if page == 1:
                logger.info(
                    "[%s][1단계] 전체 검색 결과: 총 %d건",
                    self.config.job_name,
                    total_count,
                )

            if not articles:
                state.search_completed = True
                self.ckpt_mgr.save(state)
                break

            added = 0
            skipped_ads = 0
            for item in articles:
                if self.config.exclude_ads and is_ad_item(item):
                    skipped_ads += 1
                    continue
                aid = str(item.get("articleId") or "")
                if (
                    self.config.max_articles is not None
                    and len(state.discovered_ids) >= self.config.max_articles
                ):
                    break
                if state.add_discovered(aid):
                    added += 1

            state.last_completed_page = page
            total_pages = (
                math.ceil(total_count / self.config.page_size) if total_count else 0
            )
            logger.info(
                "[%s][1단계] 페이지 %d/%d 완료 (+%d건%s, 누적 %d건)",
                self.config.job_name,
                page,
                max(total_pages, page),
                added,
                f", 광고제외 {skipped_ads}건" if skipped_ads else "",
                len(state.discovered_ids),
            )

            if page >= total_pages or (
                self.config.max_articles is not None
                and len(state.discovered_ids) >= self.config.max_articles
            ):
                state.search_completed = True

            self.ckpt_mgr.save(state)
            self._emit_progress(
                "discover",
                state,
                page=page,
                total_pages=max(total_pages, page),
            )
            if state.search_completed:
                break
            page += 1

    def _fetch_article_ids(
        self,
        state: CheckpointState,
        article_ids: list[str],
        *,
        stage_label: str = "2단계",
    ) -> None:
        """Fetch full OCR text for a list of article IDs and append each to JSONL immediately."""
        if not article_ids:
            return
        total_target = len(state.discovered_ids)
        for idx, aid in enumerate(article_ids, start=1):
            self._check_cancelled()
            if state.is_collected(aid):
                continue
            try:
                detail = self.client.get_article_detail(aid)
                record = normalize_article_record(
                    detail,
                    keyword=self.config.keyword,
                    normalize_unicode=self.config.normalize_unicode,
                )
                append_jsonl(self.jsonl_path, record)
                state.mark_collected(aid)
                self.ckpt_mgr.save(state)
                self._emit_progress(
                    "fetch",
                    state,
                    current=len(state.collected_ids),
                    total=total_target,
                    last_title=record["title"],
                    last_date=record["publish_date"],
                    last_office=record["office_name"],
                )
                logger.info(
                    "[%s][%s] (%d/%d) 본문 저장 완료: %s | %s | %s",
                    self.config.job_name,
                    stage_label,
                    len(state.collected_ids),
                    total_target,
                    record["publish_date"],
                    record["office_name"],
                    record["title"][:38],
                )
            except (BlockedOrCaptchaError, CollectionCancelledError):
                self.ckpt_mgr.save(state)
                raise
            except NewsLibraryError as exc:
                logger.error(
                    "[%s][%s] 기사 %s 수집 실패 (%d/%d): %s",
                    self.config.job_name,
                    stage_label,
                    aid,
                    idx,
                    len(article_ids),
                    exc,
                )
                state.mark_failed(aid, str(exc))
                self.ckpt_mgr.save(state)
                self._emit_progress(
                    "fetch",
                    state,
                    current=len(state.collected_ids),
                    total=total_target,
                )

    def _run_date_mode_streaming(self, state: CheckpointState) -> None:
        """Date mode: skip pre-founding dates, log every slot, and fetch OCR bodies immediately per day."""
        # 1. If resuming from an earlier checkpoint that already discovered IDs without fetching them,
        #    fetch those pending articles first so JSONL starts filling immediately.
        existing_pending = state.pending_ids(retry_failed=self.config.retry_failed)
        if existing_pending:
            logger.info(
                "[%s][이어받기] 기존 체크포인트의 미수집 기사 %d건 본문 수집을 먼저 진행합니다.",
                self.config.job_name,
                len(existing_pending),
            )
            self._fetch_article_ids(state, existing_pending, stage_label="이어받기 본문")

        if state.search_completed:
            logger.info(
                "[%s][일자별] 모든 날짜 탐색 및 수집이 이미 완료되었습니다 (%d건).",
                self.config.job_name,
                len(state.collected_ids),
            )
            return

        dates = _iter_dates(
            self.config.start_date,
            self.config.end_date,
            self.config.sample_days,
        )
        office_ids = (
            [self.config.office_id]
            if self.config.office_id
            else list(OFFICES.keys())
        )
        total_slots = len(dates) * len(office_ids)
        done_slots = 0
        unsaved_skips = 0

        for date_str in dates:
            for oid in office_ids:
                self._check_cancelled()
                done_slots += 1
                slot_key = f"{date_str}:{oid}"
                if state.is_date_completed(slot_key):
                    continue

                if (
                    self.config.max_articles is not None
                    and len(state.discovered_ids) >= self.config.max_articles
                ):
                    state.search_completed = True
                    self.ckpt_mgr.save(state)
                    return

                office_name = OFFICES.get(oid, oid)
                founding_date = OFFICE_FOUNDING_DATES.get(oid, "")
                if founding_date and date_str < founding_date:
                    state.mark_date_completed(slot_key)
                    unsaved_skips += 1
                    logger.info(
                        "[%s][일자별] %s %s (%d/%d) — 창간일(%s) 이전 자동 스킵",
                        self.config.job_name,
                        date_str,
                        office_name,
                        done_slots,
                        total_slots,
                        founding_date,
                    )
                    if unsaved_skips >= 20:
                        self.ckpt_mgr.save(state)
                        unsaved_skips = 0
                    self._emit_progress(
                        "discover",
                        state,
                        page=done_slots,
                        total_pages=total_slots,
                        current_date=date_str,
                        current_office=office_name,
                    )
                    continue

                page = 1
                day_new_ids: list[str] = []
                day_skipped_ads = 0

                while True:
                    self._check_cancelled()
                    res = self.client.list_articles_by_date(
                        date=date_str,
                        office_id=oid,
                        page=page,
                        page_size=self.config.page_size,
                        section_id=self.config.section_id,
                    )
                    day_total = res["total_count"]
                    articles = res["articles"]

                    if page == 1:
                        state.total_count += day_total

                    if not articles:
                        break

                    for item in articles:
                        if self.config.exclude_ads and is_ad_item(item):
                            day_skipped_ads += 1
                            continue
                        aid = str(item.get("articleId") or "")
                        if (
                            self.config.max_articles is not None
                            and len(state.discovered_ids) >= self.config.max_articles
                        ):
                            break
                        if state.add_discovered(aid):
                            day_new_ids.append(aid)

                    total_pages = (
                        math.ceil(day_total / self.config.page_size)
                        if day_total
                        else 0
                    )
                    if page >= total_pages or (
                        self.config.max_articles is not None
                        and len(state.discovered_ids) >= self.config.max_articles
                    ):
                        break
                    page += 1

                state.mark_date_completed(slot_key)
                self.ckpt_mgr.save(state)
                unsaved_skips = 0

                if day_new_ids or day_skipped_ads:
                    logger.info(
                        "[%s][일자별 탐색] %s %s (%d/%d) — +%d건%s (누적 %d건) → 본문 즉시 수집 시작",
                        self.config.job_name,
                        date_str,
                        office_name,
                        done_slots,
                        total_slots,
                        len(day_new_ids),
                        f", 광고제외 {day_skipped_ads}건" if day_skipped_ads else "",
                        len(state.discovered_ids),
                    )
                else:
                    logger.info(
                        "[%s][일자별 탐색] %s %s (%d/%d) — 기사 0건 (휴간/미발행)",
                        self.config.job_name,
                        date_str,
                        office_name,
                        done_slots,
                        total_slots,
                    )

                self._emit_progress(
                    "discover",
                    state,
                    page=done_slots,
                    total_pages=total_slots,
                    current_date=date_str,
                    current_office=office_name,
                )

                # Immediately fetch full OCR text for this day's newly discovered articles
                if day_new_ids:
                    self._fetch_article_ids(
                        state,
                        day_new_ids,
                        stage_label=f"{date_str} {office_name}",
                    )

                if (
                    self.config.max_articles is not None
                    and len(state.discovered_ids) >= self.config.max_articles
                ):
                    state.search_completed = True
                    self.ckpt_mgr.save(state)
                    return

        state.search_completed = True
        self.ckpt_mgr.save(state)

    def _stage2_fetch_details(self, state: CheckpointState) -> None:
        """Stage 2 (keyword mode): Fetch full OCR text for each discovered article ID."""
        pending = state.pending_ids(retry_failed=self.config.retry_failed)
        total_target = len(state.discovered_ids)
        logger.info(
            "[%s][2단계] 기사 본문(OCR) 수집 시작: 남은 기사 %d건 / 전체 %d건",
            self.config.job_name,
            len(pending),
            total_target,
        )
        self._fetch_article_ids(state, pending, stage_label="2단계")

    def _stage3_export(self, formats: Iterable[str]) -> list[Path]:
        """Stage 3: Export JSONL into requested tabular formats (CSV, Parquet)."""
        outputs: list[Path] = []
        fmt_set = {f.lower().strip() for f in formats}
        if "jsonl" in fmt_set and self.jsonl_path.exists():
            outputs.append(self.jsonl_path)

        if "csv" in fmt_set and self.jsonl_path.exists():
            count = export_csv_from_jsonl(self.jsonl_path, self.csv_path)
            logger.info(
                "[%s][3단계] CSV 저장 완료: %s (%d건)",
                self.config.job_name,
                self.csv_path,
                count,
            )
            outputs.append(self.csv_path)

        if "parquet" in fmt_set and self.jsonl_path.exists():
            try:
                count = export_parquet_from_jsonl(self.jsonl_path, self.parquet_path)
                logger.info(
                    "[%s][3단계] Parquet 저장 완료: %s (%d건)",
                    self.config.job_name,
                    self.parquet_path,
                    count,
                )
                outputs.append(self.parquet_path)
            except RuntimeError as exc:
                logger.warning("[%s][3단계] Parquet 저장 건너뜀: %s", self.config.job_name, exc)

        return outputs

    def run(self) -> CollectionSummary:
        """Execute the full 3-stage pipeline with graceful interrupt handling."""
        state = self._init_state()
        interrupted = False

        try:
            if self.config.mode == "date":
                self._run_date_mode_streaming(state)
            else:
                self._stage1_discover_by_keyword(state)
                self._stage2_fetch_details(state)
        except (KeyboardInterrupt, CollectionCancelledError):
            interrupted = True
            logger.warning(
                "[%s] 수집이 중단되었습니다. 체크포인트 저장됨: %s",
                self.config.job_name,
                self.checkpoint_path,
            )
            self.ckpt_mgr.save(state)
        except BlockedOrCaptchaError as exc:
            interrupted = True
            logger.error("[%s] 차단/CAPTCHA 감지로 중단: %s", self.config.job_name, exc)
            if self.stop_event is not None:
                self.stop_event.set()
            self.ckpt_mgr.save(state)

        self._emit_progress("export", state)
        outputs = self._stage3_export(self.config.formats)
        self._emit_progress("done", state, interrupted=interrupted)
        return CollectionSummary(
            job_name=self.config.job_name,
            keyword=self.config.keyword,
            mode=self.config.mode,
            total_matched=state.total_count,
            discovered_count=len(state.discovered_ids),
            collected_count=len(state.collected_ids),
            failed_count=len(state.failed_ids),
            interrupted=interrupted,
            output_files=outputs,
        )


def run_parallel_jobs(
    configs: list[CollectionConfig],
    *,
    max_workers: int = 2,
    stop_event: threading.Event | None = None,
    progress_callback: Callable[[dict[str, Any]], None] | None = None,
) -> list[CollectionSummary]:
    """Run multiple CollectionConfig jobs in parallel with a shared IP rate limiter."""
    if not configs:
        return []

    shared_stop = stop_event or threading.Event()
    min_delay = configs[0].min_delay
    max_delay = configs[0].max_delay
    shared_limiter = SharedRateLimiter(min_delay=min_delay, max_delay=max_delay)

    worker_count = max(1, min(max_workers, len(configs)))
    logger.info(
        "병렬 수집 시작: 총 %d개 작업, 동시 워커 %d개 (공유 요청 간격 %.1f~%.1f초)",
        len(configs),
        worker_count,
        min_delay,
        max_delay,
    )

    summaries: list[CollectionSummary] = []

    def _run_one(cfg: CollectionConfig) -> CollectionSummary:
        pipeline = NewsCollectionPipeline(
            cfg,
            stop_event=shared_stop,
            rate_limiter=shared_limiter,
            progress_callback=progress_callback,
        )
        return pipeline.run()

    with ThreadPoolExecutor(max_workers=worker_count) as executor:
        future_map = {executor.submit(_run_one, cfg): cfg for cfg in configs}
        try:
            for fut in as_completed(future_map):
                summaries.append(fut.result())
        except KeyboardInterrupt:
            shared_stop.set()
            for fut in future_map:
                fut.cancel()
            raise

    return summaries
