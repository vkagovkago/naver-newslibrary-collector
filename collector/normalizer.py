"""Text cleaning and normalization utilities for Naver News Library OCR output."""

from __future__ import annotations

import html
import re
import unicodedata
from typing import Any

from .constants import ENTITIES, GENRES, SECTIONS, VIEWER_PAGE_URL

# Matches CJK Unified Ideographs (including Extension A and Compatibility Ideographs)
_HANJA_RUN = r"[\u3400-\u4DBF\u4E00-\u9FFF\uF900-\uFAFF]+"

# Naver's translatedTitle / translatedContent wraps Hanja readings like:
#   韓国<span class='translation'>(한국)</span>
_TRANSLATION_SPAN_RE = re.compile(
    rf"({_HANJA_RUN})<span\s+class=['\"]translation['\"]>\(([^)]+)\)</span>",
    re.IGNORECASE,
)

# Fallback for any remaining <span class='translation'>(한글)</span> tags
_ANY_TRANSLATION_SPAN_RE = re.compile(
    r"<span\s+class=['\"]translation['\"]>([^<]*)</span>",
    re.IGNORECASE,
)

_BR_TAG_RE = re.compile(r"<br\s*/?>", re.IGNORECASE)
_HTML_TAG_RE = re.compile(r"<[^>]+>")
_MULTI_SPACE_RE = re.compile(r"[ \t\r\f\v]+")
_MULTI_NEWLINE_RE = re.compile(r"\n{3,}")
_SURROGATE_RE = re.compile(r"[\ud800-\udfff]")


def strip_surrogates(text: str) -> str:
    """Remove unpaired UTF-16 surrogate code points that cannot be UTF-8 encoded."""
    return _SURROGATE_RE.sub("", text)


def clean_html_text(text: str | None, *, normalize_unicode: bool = False) -> str:
    """Convert Naver HTML-formatted OCR text to clean plain text."""
    if not text:
        return ""
    s = strip_surrogates(text)
    s = _BR_TAG_RE.sub("\n", s)
    s = _HTML_TAG_RE.sub("", s)
    s = html.unescape(s)
    s = strip_surrogates(s)
    if normalize_unicode:
        s = unicodedata.normalize("NFKC", s)
    lines = [_MULTI_SPACE_RE.sub(" ", line).strip() for line in s.split("\n")]
    s = "\n".join(lines)
    s = _MULTI_NEWLINE_RE.sub("\n\n", s)
    return s.strip()


def extract_annotated_text(
    translated_html: str | None, *, normalize_unicode: bool = False
) -> str:
    """Return text keeping both Hanja and parenthesized Hangul reading, e.g. '韓国(한국)'."""
    if not translated_html:
        return ""
    s = _ANY_TRANSLATION_SPAN_RE.sub(r"\1", translated_html)
    return clean_html_text(s, normalize_unicode=normalize_unicode)


def extract_hangul_text(
    translated_html: str | None, *, normalize_unicode: bool = False
) -> str:
    """Replace Hanja words with Naver's Hangul reading annotations, e.g. '한국'."""
    if not translated_html:
        return ""
    # Replace '漢字<span class="translation">(한글)</span>' -> '한글'
    s = _TRANSLATION_SPAN_RE.sub(r"\2", translated_html)
    # Remove any unmatched translation span wrappers
    s = _ANY_TRANSLATION_SPAN_RE.sub("", s)
    return clean_html_text(s, normalize_unicode=normalize_unicode)


def build_viewer_url(article: dict[str, Any]) -> str:
    """Construct a direct Naver News Library viewer URL for an article."""
    article_id = article.get("articleId", "")
    edit_no = article.get("editNo", "1")
    publish_date = article.get("publishDate", "")
    office_id = article.get("officeId", "")
    page_no = article.get("pageNo", "")
    print_no = article.get("printNo", "")
    publish_type = article.get("publishType", "")
    return (
        f"{VIEWER_PAGE_URL}?articleId={article_id}&editNo={edit_no}"
        f"&printCount=1&publishDate={publish_date}&officeId={office_id}"
        f"&pageNo={page_no}&printNo={print_no}&publishType={publish_type}"
    )


def normalize_article_record(
    detail_article: dict[str, Any],
    *,
    keyword: str = "",
    normalize_unicode: bool = False,
) -> dict[str, Any]:
    """Transform a raw /api/article/detail/json 'article' object into a corpus record."""
    raw_title = detail_article.get("title") or ""
    trans_title = detail_article.get("translatedTitle") or raw_title
    raw_content = detail_article.get("content") or ""
    trans_content = detail_article.get("translatedContent") or raw_content

    subtitles_raw: list[str] = []
    sub_obj = detail_article.get("subtitles")
    if isinstance(sub_obj, dict):
        items = sub_obj.get("subtitle") or []
        if isinstance(items, dict):
            items = [items]
        for item in items:
            if isinstance(item, dict) and item.get("content"):
                subtitles_raw.append(
                    clean_html_text(item["content"], normalize_unicode=normalize_unicode)
                )

    section_codes: list[str] = []
    sec_obj = detail_article.get("sections")
    if isinstance(sec_obj, dict):
        secs = sec_obj.get("section") or []
        if isinstance(secs, str):
            secs = [secs]
        section_codes = [str(code) for code in secs if code]
    section_names = [SECTIONS.get(code, code) for code in section_codes]

    entity_code = str(detail_article.get("entityType") or "")
    genre_code = str(detail_article.get("articleGenre") or "")

    return {
        "article_id": str(detail_article.get("articleId") or ""),
        "keyword": keyword,
        "office_id": str(detail_article.get("officeId") or ""),
        "office_name": str(detail_article.get("officeName") or ""),
        "publish_date": str(detail_article.get("publishDate") or ""),
        "page_no": str(detail_article.get("pageNo") or ""),
        "print_no": str(detail_article.get("printNo") or ""),
        "edit_no": str(detail_article.get("editNo") or ""),
        "publish_type": str(detail_article.get("publishType") or ""),
        "section_codes": section_codes,
        "section_names": section_names,
        "entity_type": ENTITIES.get(entity_code, entity_code),
        "article_genre": GENRES.get(genre_code, genre_code),
        "chinese_char_yn": bool(detail_article.get("chineseCharYn", False)),
        "title": clean_html_text(raw_title, normalize_unicode=normalize_unicode),
        "title_annotated": extract_annotated_text(
            trans_title, normalize_unicode=normalize_unicode
        ),
        "title_hangul": extract_hangul_text(
            trans_title, normalize_unicode=normalize_unicode
        ),
        "subtitles": subtitles_raw,
        "content": clean_html_text(raw_content, normalize_unicode=normalize_unicode),
        "content_annotated": extract_annotated_text(
            trans_content, normalize_unicode=normalize_unicode
        ),
        "content_hangul": extract_hangul_text(
            trans_content, normalize_unicode=normalize_unicode
        ),
        "article_outline": str(detail_article.get("articleOutline") or ""),
        "viewer_url": build_viewer_url(detail_article),
    }
