"""Unit tests for normalizer, checkpointing, storage, and constants."""

from __future__ import annotations

import csv
import tempfile
import unittest
from pathlib import Path

from collector.checkpoint import CheckpointManager, CheckpointState
from collector.constants import resolve_office_id, resolve_section_id
from collector.normalizer import (
    clean_html_text,
    extract_annotated_text,
    extract_hangul_text,
    normalize_article_record,
)
from collector.pipeline import (
    CollectionConfig,
    NewsCollectionPipeline,
    _iter_dates,
    is_ad_item,
)
from collector.storage import append_jsonl, export_csv_from_jsonl, read_jsonl


class TestConstants(unittest.TestCase):
    def test_resolve_office(self) -> None:
        self.assertEqual(resolve_office_id("동아일보"), "00020")
        self.assertEqual(resolve_office_id("00009"), "00009")
        with self.assertRaises(ValueError):
            resolve_office_id("없는신문")

    def test_resolve_section(self) -> None:
        self.assertEqual(resolve_section_id("경제"), "101")
        self.assertEqual(resolve_section_id("100"), "100")
        with self.assertRaises(ValueError):
            resolve_section_id("999")


class TestNormalizer(unittest.TestCase):
    def test_clean_html_text(self) -> None:
        raw = "제목 &lt;上&gt;<br>본문  <strong class=\"highlight\">컴퓨터</strong><br><br><br>다음 문단"
        self.assertEqual(clean_html_text(raw), "제목 <上>\n본문 컴퓨터\n\n다음 문단")

    def test_unpaired_surrogate_sanitization(self) -> None:
        dirty = "옛한자\ud848테스트"
        self.assertEqual(clean_html_text(dirty), "옛한자테스트")
        with tempfile.TemporaryDirectory() as tmp:
            jsonl_path = Path(tmp) / "surrogate.jsonl"
            append_jsonl(jsonl_path, {"title": dirty, "content": "본문\ud848끝"})
            recs = read_jsonl(jsonl_path)
            self.assertEqual(recs[0]["title"], "옛한자테스트")
            self.assertEqual(recs[0]["content"], "본문끝")

    def test_hanja_extraction(self) -> None:
        trans = (
            "21卋紀<span class='translation'>(세기)</span>에의 도전 "
            "韓国<span class='translation'>(한국)</span>첨단産業<span class='translation'>(산업)</span>"
        )
        self.assertEqual(
            extract_annotated_text(trans),
            "21卋紀(세기)에의 도전 韓国(한국)첨단産業(산업)",
        )
        self.assertEqual(
            extract_hangul_text(trans),
            "21세기에의 도전 한국첨단산업",
        )

    def test_normalize_article_record(self) -> None:
        sample = {
            "articleId": "1985010800099201010",
            "officeId": "00009",
            "officeName": "매일경제",
            "pageNo": "1",
            "printNo": "5799",
            "editNo": "1",
            "publishDate": "1985-01-08",
            "publishType": "00020",
            "entityType": "00100",
            "articleGenre": "00108",
            "chineseCharYn": True,
            "sections": {"section": ["101"]},
            "title": "韓国첨단産業 &lt;4&gt;",
            "translatedTitle": "韓国<span class='translation'>(한국)</span>첨단産業<span class='translation'>(산업)</span> &lt;4&gt;",
            "subtitles": {"subtitle": [{"content": "부제1"}]},
            "content": "본문<br>내용",
            "translatedContent": "本문<span class='translation'>(본)</span><br>내용",
            "articleOutline": "(165,365),(2025,365)",
        }
        rec = normalize_article_record(sample, keyword="컴퓨터")
        self.assertEqual(rec["office_name"], "매일경제")
        self.assertEqual(rec["section_names"], ["경제"])
        self.assertEqual(rec["entity_type"], "기사")
        self.assertEqual(rec["article_genre"], "기획/연재")
        self.assertEqual(rec["title"], "韓国첨단産業 <4>")
        self.assertEqual(rec["title_hangul"], "한국첨단산업 <4>")
        self.assertEqual(rec["subtitles"], ["부제1"])
        self.assertIn("articleId=1985010800099201010", rec["viewer_url"])


class TestCheckpointAndStorage(unittest.TestCase):
    def test_checkpoint_roundtrip(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            ckpt_path = Path(tmp) / "job.checkpoint.json"
            mgr = CheckpointManager(ckpt_path)
            state = CheckpointState(query={"keyword": "컴퓨터"}, total_count=5)
            state.add_discovered("A1")
            state.add_discovered("A2")
            state.add_discovered("A1")  # duplicate ignored
            state.mark_collected("A1")
            state.mark_failed("A2", "timeout")
            state.mark_date_completed("1985-01-08:00009")
            mgr.save(state)

            loaded = mgr.load()
            self.assertEqual(loaded.discovered_ids, ["A1", "A2"])
            self.assertEqual(loaded.collected_ids, ["A1"])
            self.assertTrue(loaded.is_date_completed("1985-01-08:00009"))
            self.assertFalse(loaded.is_date_completed("1985-01-09:00009"))
            self.assertEqual(loaded.pending_ids(retry_failed=True), ["A2"])
            self.assertEqual(loaded.pending_ids(retry_failed=False), [])

    def test_is_ad_item(self) -> None:
        self.assertTrue(is_ad_item({"entityType": "01100", "sections": {"section": ["138"]}}))
        self.assertTrue(is_ad_item({"entityType": "00100", "sections": {"section": ["138"]}}))
        self.assertFalse(is_ad_item({"entityType": "00100", "sections": {"section": ["101"]}}))

    def test_iter_dates_sample_days(self) -> None:
        days = _iter_dates("1985-01-01", "1985-03-31", sample_days=(1, 15, 31))
        self.assertEqual(
            days,
            [
                "1985-01-01",
                "1985-01-15",
                "1985-01-31",
                "1985-02-01",
                "1985-02-15",
                "1985-03-01",
                "1985-03-15",
                "1985-03-31",
            ],
        )

    def test_date_mode_founding_skip_and_resume_streaming(self) -> None:
        class FakeClient:
            def __init__(self) -> None:
                self.list_calls: list[tuple[str, str]] = []
                self.detail_calls: list[str] = []

            def list_articles_by_date(self, *, date: str, office_id: str, **kwargs):
                self.list_calls.append((date, office_id))
                return {
                    "total_count": 1,
                    "page": 1,
                    "page_size": 20,
                    "articles": [{"articleId": f"{date}-{office_id}-1", "entityType": "00100"}],
                }

            def get_article_detail(self, article_id: str):
                self.detail_calls.append(article_id)
                return {
                    "articleId": article_id,
                    "officeId": "00020",
                    "officeName": "동아일보",
                    "publishDate": "1920-04-05",
                    "title": f"제목-{article_id}",
                    "content": "본문",
                }

        with tempfile.TemporaryDirectory() as tmp:
            out_dir = Path(tmp)
            # Simulate an existing v2 checkpoint with 1 previously-discovered uncollected ID
            ckpt_path = out_dir / "job.checkpoint.json"
            mgr = CheckpointManager(ckpt_path)
            old_state = CheckpointState(
                query={"mode": "date"},
                discovered_ids=["OLD-ID-1"],
                collected_ids=[],
                completed_dates=[],
            )
            mgr.save(old_state)

            fake = FakeClient()
            cfg = CollectionConfig(
                keyword="",
                start_date="1920-04-05",
                end_date="1920-04-05",
                mode="date",
                output_dir=out_dir,
                job_name="job",
                formats=("jsonl",),
                resume=True,
            )
            summary = NewsCollectionPipeline(cfg, client=fake).run()

            # On 1920-04-05, only 동아일보(00020) and 조선일보(00023) existed;
            # 매일경제(1966), 경향신문(1946), 한겨레(1988) must be skipped with 0 API calls.
            self.assertEqual(
                sorted(fake.list_calls),
                [("1920-04-05", "00020"), ("1920-04-05", "00023")],
            )
            # Previously pending OLD-ID-1 fetched first, then the 2 new day articles immediately
            self.assertEqual(fake.detail_calls[0], "OLD-ID-1")
            self.assertEqual(summary.collected_count, 3)
            self.assertEqual(len(read_jsonl(out_dir / "job.jsonl")), 3)

    def test_jsonl_and_csv_export(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            jsonl_path = Path(tmp) / "test.jsonl"
            csv_path = Path(tmp) / "test.csv"
            rec = {
                "article_id": "123",
                "keyword": "컴퓨터",
                "office_id": "00009",
                "office_name": "매일경제",
                "publish_date": "1985-01-08",
                "page_no": "1",
                "print_no": "100",
                "edit_no": "1",
                "publish_type": "00020",
                "section_codes": ["101"],
                "section_names": ["경제"],
                "entity_type": "기사",
                "article_genre": "뉴스",
                "chinese_char_yn": False,
                "title": "제목",
                "title_annotated": "제목",
                "title_hangul": "제목",
                "subtitles": ["부제1", "부제2"],
                "content": "본문",
                "content_annotated": "본문",
                "content_hangul": "본문",
                "article_outline": "",
                "viewer_url": "https://example.com",
            }
            append_jsonl(jsonl_path, rec)
            self.assertEqual(len(read_jsonl(jsonl_path)), 1)

            count = export_csv_from_jsonl(jsonl_path, csv_path)
            self.assertEqual(count, 1)
            with csv_path.open("r", encoding="utf-8-sig", newline="") as f:
                rows = list(csv.DictReader(f))
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0]["subtitles"], "부제1 | 부제2")


if __name__ == "__main__":
    unittest.main()
