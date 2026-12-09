"""HTTP client for Naver News Library internal JSON APIs with rate limiting and retry."""

from __future__ import annotations

import logging
import random
import threading
import time
from typing import Any

import requests

from .constants import (
    API_ARTICLE_DETAIL,
    API_ARTICLE_LIST_BY_DATE,
    API_SEARCH_ARTICLE,
    API_SEARCH_COUNT_BY_OFFICE,
    ARTICLE_DETAIL_CODE,
    DATE_LIST_DETAIL_CODE,
    DATE_SEARCH_PAGE_URL,
    SEARCH_DETAIL_CODE,
    SEARCH_PAGE_URL,
    SORT_ORDERS,
    VIEWER_PAGE_URL,
)

logger = logging.getLogger(__name__)

DEFAULT_USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/124.0.0.0 Safari/537.36"
)


class NewsLibraryError(Exception):
    """Base error for Naver News Library API client."""


class BlockedOrCaptchaError(NewsLibraryError):
    """Raised when the server indicates rate-limiting, IP block, or CAPTCHA."""


class CollectionCancelledError(NewsLibraryError):
    """Raised when collection is cancelled via stop_event."""


class SharedRateLimiter:
    """Thread-safe global rate limiter shared across parallel worker clients."""

    def __init__(self, min_delay: float = 1.0, max_delay: float = 2.5) -> None:
        if min_delay < 0 or max_delay < min_delay:
            raise ValueError("min_delay must be >= 0 and max_delay >= min_delay")
        self.min_delay = min_delay
        self.max_delay = max_delay
        self._lock = threading.Lock()
        self._next_allowed_time: float = 0.0

    def acquire(self, stop_event: threading.Event | None = None) -> None:
        if stop_event is not None and stop_event.is_set():
            raise CollectionCancelledError("사용자가 수집을 중단했습니다.")

        with self._lock:
            now = time.monotonic()
            wait_for = max(0.0, self._next_allowed_time - now)
            jitter = random.uniform(self.min_delay, self.max_delay)
            self._next_allowed_time = max(now, self._next_allowed_time) + jitter

        if wait_for > 0:
            if stop_event is not None:
                if stop_event.wait(timeout=wait_for):
                    raise CollectionCancelledError("사용자가 수집을 중단했습니다.")
            else:
                time.sleep(wait_for)


class NaverNewsLibraryClient:
    """Rate-limited client for newslibrary.naver.com JSON endpoints."""

    def __init__(
        self,
        *,
        min_delay: float = 1.0,
        max_delay: float = 2.5,
        timeout: float = 15.0,
        max_retries: int = 3,
        user_agent: str = DEFAULT_USER_AGENT,
        stop_event: threading.Event | None = None,
        rate_limiter: SharedRateLimiter | None = None,
    ) -> None:
        if min_delay < 0 or max_delay < min_delay:
            raise ValueError("min_delay must be >= 0 and max_delay >= min_delay")
        self.min_delay = min_delay
        self.max_delay = max_delay
        self.timeout = timeout
        self.max_retries = max_retries
        self.stop_event = stop_event
        self.rate_limiter = rate_limiter
        self._last_request_time: float | None = None

        self.session = requests.Session()
        self.session.headers.update(
            {
                "User-Agent": user_agent,
                "Accept": "application/json, text/javascript, */*; q=0.01",
                "Accept-Language": "ko-KR,ko;q=0.9,en-US;q=0.8,en;q=0.7",
                "X-Requested-With": "XMLHttpRequest",
            }
        )

    def _sleep_interruptible(self, seconds: float) -> None:
        if seconds <= 0:
            return
        if self.stop_event is not None:
            if self.stop_event.wait(timeout=seconds):
                raise CollectionCancelledError("사용자가 수집을 중단했습니다.")
        else:
            time.sleep(seconds)

    def _wait_rate_limit(self) -> None:
        """Sleep with random jitter between requests to respect server rate limits."""
        if self.stop_event is not None and self.stop_event.is_set():
            raise CollectionCancelledError("사용자가 수집을 중단했습니다.")
        if self.rate_limiter is not None:
            self.rate_limiter.acquire(self.stop_event)
            return
        if self._last_request_time is None:
            return
        delay = random.uniform(self.min_delay, self.max_delay)
        elapsed = time.monotonic() - self._last_request_time
        remaining = delay - elapsed
        if remaining > 0:
            self._sleep_interruptible(remaining)

    def _request_json(
        self,
        url: str,
        params: dict[str, Any],
        *,
        referer: str,
    ) -> dict[str, Any]:
        last_exc: Exception | None = None

        for attempt in range(1, self.max_retries + 1):
            self._wait_rate_limit()
            self._last_request_time = time.monotonic()

            try:
                resp = self.session.get(
                    url,
                    params=params,
                    headers={"Referer": referer},
                    timeout=self.timeout,
                )
            except requests.RequestException as exc:
                last_exc = exc
                backoff = min(30.0, (2.0**attempt) + random.uniform(0.5, 1.5))
                logger.warning(
                    "네트워크 오류 (시도 %d/%d): %s — %.1f초 후 재시도",
                    attempt,
                    self.max_retries,
                    exc,
                    backoff,
                )
                time.sleep(backoff)
                continue

            if resp.status_code in (403, 429):
                raise BlockedOrCaptchaError(
                    f"서버 접근 제한 감지 (HTTP {resp.status_code}). "
                    "요청 간격을 늘리고 잠시 후 --resume 옵션으로 이어받으세요."
                )

            if resp.status_code >= 500:
                backoff = min(30.0, (2.0**attempt) + random.uniform(0.5, 1.5))
                logger.warning(
                    "서버 일시 오류 HTTP %d (시도 %d/%d) — %.1f초 후 재시도",
                    resp.status_code,
                    attempt,
                    self.max_retries,
                    backoff,
                )
                last_exc = NewsLibraryError(f"HTTP {resp.status_code}: {resp.text[:200]}")
                time.sleep(backoff)
                continue

            if resp.status_code != 200:
                raise NewsLibraryError(
                    f"예상치 못한 HTTP 상태 코드 {resp.status_code}: {resp.text[:200]}"
                )

            text_head = resp.text[:500].lower()
            if "captcha" in text_head or "nid.naver.com" in text_head:
                raise BlockedOrCaptchaError(
                    "CAPTCHA 또는 로그인/보안 확인 페이지가 감지되었습니다. "
                    "수집을 중단합니다. 잠시 후 --resume 으로 이어받으세요."
                )

            try:
                data = resp.json()
            except ValueError as exc:
                raise NewsLibraryError(
                    f"JSON 파싱 실패 (응답 앞부분: {resp.text[:200]!r})"
                ) from exc

            if isinstance(data, dict) and "error" in data:
                err = data["error"]
                raise NewsLibraryError(f"API 오류 응답: {err}")

            return data

        raise NewsLibraryError(f"최대 재시도 횟수({self.max_retries}) 초과") from last_exc

    def search_articles(
        self,
        *,
        keyword: str,
        start_date: str,
        end_date: str,
        page: int = 1,
        page_size: int = 20,
        office_id: str = "",
        section_id: str = "",
        sort: str = "relevance",
    ) -> dict[str, Any]:
        """Query /api/search/article/json for a single page of search results."""
        order_code = SORT_ORDERS.get(sort, sort)
        params = {
            "keyword": keyword,
            "page": str(page),
            "pageSize": str(page_size),
            "startDate": start_date,
            "endDate": end_date,
            "order": order_code,
            "detailCode": SEARCH_DETAIL_CODE,
            "officeId": office_id,
            "includeSectionId": section_id,
        }
        data = self._request_json(
            API_SEARCH_ARTICLE,
            params,
            referer=SEARCH_PAGE_URL,
        )
        result = data.get("result") or {}
        raw_articles = (result.get("articles") or {}).get("article") or []
        if isinstance(raw_articles, dict):
            raw_articles = [raw_articles]

        return {
            "total_count": int(result.get("articleCount") or 0),
            "total_all_offices_count": int(result.get("totalArticleCount") or 0),
            "page": int(result.get("page") or page),
            "page_size": int(result.get("pageSize") or page_size),
            "articles": raw_articles,
        }

    def get_office_counts(
        self,
        *,
        keyword: str,
        start_date: str,
        end_date: str,
    ) -> list[dict[str, Any]]:
        """Query /api/search/countByOffice/json to check article counts per newspaper."""
        params = {
            "keyword": keyword,
            "startDate": start_date,
            "endDate": end_date,
        }
        data = self._request_json(
            API_SEARCH_COUNT_BY_OFFICE,
            params,
            referer=SEARCH_PAGE_URL,
        )
        units = ((data.get("result") or {}).get("countUnits") or {}).get(
            "countUnit"
        ) or []
        if isinstance(units, dict):
            units = [units]
        return units

    def list_articles_by_date(
        self,
        *,
        date: str,
        office_id: str,
        page: int = 1,
        page_size: int = 20,
        section_id: str = "",
        publish_type: str = "",
    ) -> dict[str, Any]:
        """Query /api/article/list/json for all articles on a given date and newspaper (no keyword)."""
        params = {
            "date": date,
            "officeId": office_id,
            "publishType": publish_type,
            "sectionNo": section_id,
            "page": str(page),
            "pageSize": str(page_size),
            "detailCode": DATE_LIST_DETAIL_CODE,
        }
        data = self._request_json(
            API_ARTICLE_LIST_BY_DATE,
            params,
            referer=DATE_SEARCH_PAGE_URL,
        )
        result = data.get("result") or {}
        raw_articles = (result.get("articles") or {}).get("article") or []
        if isinstance(raw_articles, dict):
            raw_articles = [raw_articles]

        return {
            "total_count": int(result.get("articleCount") or 0),
            "page": int(result.get("page") or page),
            "page_size": int(result.get("pageSize") or page_size),
            "articles": raw_articles,
        }

    def get_article_detail(self, article_id: str) -> dict[str, Any]:
        """Fetch full OCR text, translated text, and metadata for a single article."""
        params = {
            "articleId": article_id,
            "detailCode": ARTICLE_DETAIL_CODE,
        }
        data = self._request_json(
            API_ARTICLE_DETAIL,
            params,
            referer=f"{VIEWER_PAGE_URL}?articleId={article_id}",
        )
        article = (data.get("result") or {}).get("article")
        if not isinstance(article, dict):
            raise NewsLibraryError(f"기사 상세 정보를 찾을 수 없습니다: {article_id}")
        return article
