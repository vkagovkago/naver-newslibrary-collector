"""CLI entry point for Naver News Library (1920-1999) historical newspaper collector."""

from __future__ import annotations

import argparse
import datetime as dt
import logging
import re
import sys
from pathlib import Path

from collector.client import NaverNewsLibraryClient
from collector.constants import (
    MAX_SERVICE_DATE,
    MIN_SERVICE_DATE,
    OFFICES,
    SECTIONS,
    SORT_ORDERS,
    resolve_office_id,
    resolve_section_id,
)
from collector.pipeline import (
    CollectionConfig,
    CollectionSummary,
    NewsCollectionPipeline,
    run_parallel_jobs,
)


def _validate_date(value: str) -> str:
    try:
        parsed = dt.date.fromisoformat(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(
            f"날짜 형식이 올바르지 않습니다: '{value}' (예: 1985-01-01)"
        ) from exc
    min_d = dt.date.fromisoformat(MIN_SERVICE_DATE)
    max_d = dt.date.fromisoformat(MAX_SERVICE_DATE)
    if parsed < min_d or parsed > max_d:
        raise argparse.ArgumentTypeError(
            f"날짜는 {MIN_SERVICE_DATE} ~ {MAX_SERVICE_DATE} 범위여야 합니다: '{value}'"
        )
    return value


def _slugify(text: str) -> str:
    cleaned = re.sub(r"[^\w가-힣-]+", "_", text.strip())
    return cleaned.strip("_") or "articles"


def _parse_keywords(raw: str | None) -> list[str]:
    if not raw:
        return []
    parts = [p.strip() for p in re.split(r"[,\n]+", raw) if p.strip()]
    seen: set[str] = set()
    unique: list[str] = []
    for p in parts:
        if p not in seen:
            seen.add(p)
            unique.append(p)
    return unique


def _parse_sample_days(raw: str | None) -> tuple[int, ...]:
    if not raw or not raw.strip():
        return ()
    days: set[int] = set()
    for token in re.split(r"[,\s]+", raw.strip()):
        if not token:
            continue
        try:
            val = int(token)
        except ValueError as exc:
            raise ValueError(f"샘플링 일자는 1~31 사이의 숫자여야 합니다: '{token}'") from exc
        if val < 1 or val > 31:
            raise ValueError(f"샘플링 일자는 1~31 범위여야 합니다: {val}")
        days.add(val)
    return tuple(sorted(days))


def _print_options() -> None:
    print("=== 지원 언론사 (--office) ===")
    for code, name in OFFICES.items():
        print(f"  {code} : {name}")
    print("\n=== 지원 섹션 (--section) ===")
    for code, name in SECTIONS.items():
        print(f"  {code} : {name}")
    print("\n=== 정렬 방식 (--sort) ===")
    print("  relevance : 정확도순 (기본값)")
    print("  oldest    : 과거순")
    print("  latest    : 최신순")
    print("\n=== 수집 모드 (--mode) ===")
    print("  keyword   : 키워드 검색 수집 (쉼표로 다중 키워드 병렬 수집 지원)")
    print("  date      : 일자별 전체 수집 (검색어 없이 기간·언론사 전체 수집)")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="main.py",
        description=(
            "네이버 뉴스 라이브러리(1920~1999) 과거 신문 기사 OCR 텍스트 및 메타데이터 수집기 "
            "(비상업적 학술·연구 목적 전용)"
        ),
    )
    parser.add_argument(
        "--list-options",
        action="store_true",
        help="지원하는 언론사, 섹션, 정렬, 모드 목록을 출력하고 종료합니다.",
    )
    parser.add_argument(
        "--mode",
        choices=["keyword", "date"],
        default="keyword",
        help="수집 모드: keyword(키워드 검색, 기본값) 또는 date(검색어 없이 일자별 전체 수집)",
    )
    parser.add_argument(
        "-k",
        "--keyword",
        type=str,
        default="",
        help="검색할 키워드. 쉼표(,)로 여러 개 입력 시 병렬 수집 (예: '컴퓨터,반도체')",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=2,
        help="다중 키워드 병렬 수집 시 동시 워커 수 (기본값: 2, 권장: 1~3)",
    )
    parser.add_argument(
        "--start-date",
        type=_validate_date,
        default="1980-01-01",
        help=f"검색 시작일 YYYY-MM-DD (기본값: 1980-01-01, 최소: {MIN_SERVICE_DATE})",
    )
    parser.add_argument(
        "--end-date",
        type=_validate_date,
        default="1989-12-31",
        help=f"검색 종료일 YYYY-MM-DD (기본값: 1989-12-31, 최대: {MAX_SERVICE_DATE})",
    )
    parser.add_argument(
        "--sample-days",
        type=str,
        default="",
        help="date 모드 전용: 매월 특정 일자만 샘플링 수집 (쉼표 구분, 예: '1' 또는 '1,15')",
    )
    parser.add_argument(
        "--office",
        type=str,
        default="",
        help="특정 언론사 필터 (이름 또는 코드, 예: 동아일보 또는 00020). 미지정 시 전체 언론사.",
    )
    parser.add_argument(
        "--section",
        type=str,
        default="",
        help="특정 섹션 필터 (이름 또는 코드, 예: 경제 또는 101). 미지정 시 전체 섹션.",
    )
    parser.add_argument(
        "--sort",
        choices=list(SORT_ORDERS.keys()),
        default="relevance",
        help="정렬 순서 (keyword 모드 전용, 기본값: relevance)",
    )
    parser.add_argument(
        "--page-size",
        type=int,
        default=20,
        help="API 페이지당 기사 수 (기본값: 20)",
    )
    parser.add_argument(
        "--max-articles",
        type=int,
        default=None,
        help="작업당 최대 수집 기사 수 제한 (테스트/샘플링용). 미지정 시 전체 수집.",
    )
    parser.add_argument(
        "--max-pages",
        type=int,
        default=None,
        help="최대 탐색 검색 페이지 수 제한 (keyword 모드 전용).",
    )
    parser.add_argument(
        "--min-delay",
        type=float,
        default=1.0,
        help="요청 간 최소 대기 시간(초) (기본값: 1.0)",
    )
    parser.add_argument(
        "--max-delay",
        type=float,
        default=2.5,
        help="요청 간 최대 대기 시간(초) (기본값: 2.5)",
    )
    parser.add_argument(
        "--include-ads",
        action="store_true",
        help="광고(돌출광고·전단광고·소형광고 등)도 포함하여 수집합니다. (기본값: 광고 제외)",
    )
    parser.add_argument(
        "--normalize-unicode",
        action="store_true",
        help="텍스트에 Unicode NFKC 정규화를 적용합니다.",
    )
    parser.add_argument(
        "-o",
        "--output-dir",
        type=Path,
        default=Path("output"),
        help="결과 파일 및 체크포인트 저장 디렉토리 (기본값: ./output)",
    )
    parser.add_argument(
        "--job-name",
        type=str,
        default="",
        help="출력 파일 접두어 (단일 작업 시 사용, 미지정 시 자동 생성)",
    )
    parser.add_argument(
        "--formats",
        nargs="+",
        choices=["jsonl", "csv", "parquet"],
        default=["jsonl", "csv"],
        help="출력 포맷 목록 (기본값: jsonl csv)",
    )
    parser.add_argument(
        "--resume",
        action="store_true",
        help="기존 체크포인트에서 중단된 수집을 이어서 진행합니다.",
    )
    parser.add_argument(
        "--no-retry-failed",
        action="store_true",
        help="--resume 시 이전에 실패한 기사 ID는 재시도하지 않고 건너뜁니다.",
    )
    parser.add_argument(
        "--count-only",
        action="store_true",
        help="기사를 수집하지 않고 언론사별 검색 건수만 조회합니다 (keyword 모드).",
    )
    parser.add_argument(
        "-v",
        "--verbose",
        action="store_true",
        help="상세 디버그 로그를 출력합니다.",
    )
    return parser


def _print_summaries(summaries: list[CollectionSummary]) -> None:
    print("\n================ 수집 결과 요약 ================")
    for s in summaries:
        label = f"일자별전체({s.job_name})" if s.mode == "date" else f"키워드='{s.keyword}'"
        print(f"\n[{label}]")
        print(f"  전체 매칭 수      : {s.total_matched:,}건")
        print(f"  탐색된 기사 ID 수 : {s.discovered_count:,}건")
        print(f"  수집 완료 기사 수 : {s.collected_count:,}건")
        print(f"  수집 실패 기사 수 : {s.failed_count:,}건")
        print(f"  중단 여부         : {'예 (--resume 으로 이어받기 가능)' if s.interrupted else '아니오 (완료)'}")
        if s.output_files:
            print("  저장된 파일:")
            for path in s.output_files:
                print(f"    - {path.resolve()}")
    print("================================================")


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.list_options:
        _print_options()
        return 0

    if args.start_date > args.end_date:
        parser.error(
            f"--start-date({args.start_date})는 --end-date({args.end_date})보다 늦을 수 없습니다."
        )

    keywords = _parse_keywords(args.keyword)
    if args.mode == "keyword" and not keywords:
        parser.error("keyword 모드에서는 --keyword 옵션이 필요합니다. (예: --keyword 컴퓨터)")

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
        datefmt="%H:%M:%S",
    )

    try:
        office_id = resolve_office_id(args.office) if args.office else ""
        section_id = resolve_section_id(args.section) if args.section else ""
        sample_days = _parse_sample_days(args.sample_days)
    except ValueError as exc:
        parser.error(str(exc))

    if args.count_only:
        if args.mode != "keyword":
            parser.error("--count-only 는 keyword 모드에서만 사용할 수 있습니다.")
        client = NaverNewsLibraryClient(
            min_delay=args.min_delay, max_delay=args.max_delay
        )
        for kw in keywords:
            counts = client.get_office_counts(
                keyword=kw,
                start_date=args.start_date,
                end_date=args.end_date,
            )
            print(
                f"\n[검색 건수 요약] 키워드='{kw}', 기간={args.start_date} ~ {args.end_date}"
            )
            for item in counts:
                name = item.get("officeName") or OFFICES.get(
                    str(item.get("officeId", "")), "전체"
                )
                cnt = item.get("articleCount", 0)
                print(f"  - {name:6s} : {int(cnt):,}건")
        return 0

    date_tag = f"{args.start_date.replace('-', '')}_{args.end_date.replace('-', '')}"
    office_tag = f"_{office_id}" if office_id else ""

    if args.mode == "date":
        sample_tag = (
            f"_d{'-'.join(str(d) for d in sample_days)}" if sample_days else ""
        )
        job_name = args.job_name.strip() or f"all_{date_tag}{sample_tag}{office_tag}"
        config = CollectionConfig(
            keyword="",
            start_date=args.start_date,
            end_date=args.end_date,
            mode="date",
            sample_days=sample_days,
            office_id=office_id,
            section_id=section_id,
            page_size=args.page_size,
            max_articles=args.max_articles,
            min_delay=args.min_delay,
            max_delay=args.max_delay,
            exclude_ads=not args.include_ads,
            normalize_unicode=args.normalize_unicode,
            output_dir=args.output_dir,
            job_name=job_name,
            formats=tuple(args.formats),
            resume=args.resume,
            retry_failed=not args.no_retry_failed,
        )
        summaries = [NewsCollectionPipeline(config).run()]
    elif len(keywords) == 1:
        kw = keywords[0]
        job_name = args.job_name.strip() or f"{_slugify(kw)}_{date_tag}{office_tag}"
        config = CollectionConfig(
            keyword=kw,
            start_date=args.start_date,
            end_date=args.end_date,
            mode="keyword",
            office_id=office_id,
            section_id=section_id,
            sort=args.sort,
            page_size=args.page_size,
            max_articles=args.max_articles,
            max_pages=args.max_pages,
            min_delay=args.min_delay,
            max_delay=args.max_delay,
            exclude_ads=not args.include_ads,
            normalize_unicode=args.normalize_unicode,
            output_dir=args.output_dir,
            job_name=job_name,
            formats=tuple(args.formats),
            resume=args.resume,
            retry_failed=not args.no_retry_failed,
        )
        summaries = [NewsCollectionPipeline(config).run()]
    else:
        configs = [
            CollectionConfig(
                keyword=kw,
                start_date=args.start_date,
                end_date=args.end_date,
                mode="keyword",
                office_id=office_id,
                section_id=section_id,
                sort=args.sort,
                page_size=args.page_size,
                max_articles=args.max_articles,
                max_pages=args.max_pages,
                min_delay=args.min_delay,
                max_delay=args.max_delay,
                exclude_ads=not args.include_ads,
                normalize_unicode=args.normalize_unicode,
                output_dir=args.output_dir,
                job_name=f"{_slugify(kw)}_{date_tag}{office_tag}",
                formats=tuple(args.formats),
                resume=args.resume,
                retry_failed=not args.no_retry_failed,
            )
            for kw in keywords
        ]
        summaries = run_parallel_jobs(configs, max_workers=args.workers)

    _print_summaries(summaries)
    return 1 if any(s.interrupted for s in summaries) else 0


if __name__ == "__main__":
    sys.exit(main())
