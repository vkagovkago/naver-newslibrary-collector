"""Storage exporters for JSONL (streaming), CSV (Excel-friendly UTF-8 BOM), and Parquet."""

from __future__ import annotations

import csv
import json
import logging
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)

CSV_COLUMNS = [
    "article_id",
    "keyword",
    "office_id",
    "office_name",
    "publish_date",
    "page_no",
    "print_no",
    "edit_no",
    "publish_type",
    "section_codes",
    "section_names",
    "entity_type",
    "article_genre",
    "chinese_char_yn",
    "title",
    "title_annotated",
    "title_hangul",
    "subtitles",
    "content",
    "content_annotated",
    "content_hangul",
    "article_outline",
    "viewer_url",
]


def _sanitize_utf8_text(text: str) -> str:
    """Ensure a string contains no unpaired UTF-16 surrogates."""
    return text.encode("utf-8", errors="ignore").decode("utf-8")


def append_jsonl(path: Path, record: dict[str, Any]) -> None:
    """Append a single normalized article record as one JSON line."""
    path.parent.mkdir(parents=True, exist_ok=True)
    line = _sanitize_utf8_text(json.dumps(record, ensure_ascii=False))
    with path.open("a", encoding="utf-8") as f:
        f.write(line + "\n")


def read_jsonl(path: Path) -> list[dict[str, Any]]:
    """Read all records from a JSONL file."""
    if not path.exists():
        return []
    records: list[dict[str, Any]] = []
    with path.open("r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                records.append(json.loads(line))
    return records


def _flatten_for_tabular(record: dict[str, Any]) -> dict[str, Any]:
    flat: dict[str, Any] = {}
    for col in CSV_COLUMNS:
        val = record.get(col, "")
        if isinstance(val, list):
            flat[col] = _sanitize_utf8_text(" | ".join(str(x) for x in val))
        elif isinstance(val, str):
            flat[col] = _sanitize_utf8_text(val)
        else:
            flat[col] = val
    return flat


def export_csv_from_jsonl(jsonl_path: Path, csv_path: Path) -> int:
    """Convert collected JSONL records into UTF-8-SIG CSV (Excel-safe Korean)."""
    records = read_jsonl(jsonl_path)
    csv_path.parent.mkdir(parents=True, exist_ok=True)
    with csv_path.open("w", encoding="utf-8-sig", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=CSV_COLUMNS)
        writer.writeheader()
        for rec in records:
            writer.writerow(_flatten_for_tabular(rec))
    return len(records)


def export_parquet_from_jsonl(jsonl_path: Path, parquet_path: Path) -> int:
    """Convert collected JSONL records into Apache Parquet (requires pandas + pyarrow)."""
    try:
        import pandas as pd  # type: ignore[import-not-found]
    except ImportError as exc:
        raise RuntimeError(
            "Parquet 저장을 위해서는 pandas와 pyarrow가 필요합니다. "
            "`pip install pandas pyarrow`로 설치해주세요."
        ) from exc

    records = read_jsonl(jsonl_path)
    parquet_path.parent.mkdir(parents=True, exist_ok=True)
    rows = [_flatten_for_tabular(r) for r in records]
    df = pd.DataFrame(rows, columns=CSV_COLUMNS)
    df.to_parquet(parquet_path, index=False)
    return len(records)
