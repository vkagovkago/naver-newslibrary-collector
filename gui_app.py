"""Desktop GUI application for Naver News Library (1920-1999) Collector.

Supports:
- Keyword search mode (single or multiple keywords in parallel with shared rate limiter)
- Date-by-date full collection mode (no keyword required)
- Ad filtering, Hanja->Hangul conversion, checkpoint/resume, JSONL & CSV export
"""

from __future__ import annotations

import ctypes
import datetime as dt
import logging
import os
import queue
import re
import sys
import threading
import tkinter as tk
from pathlib import Path
from tkinter import filedialog, messagebox, scrolledtext, ttk
from typing import Any

from collector.client import NaverNewsLibraryClient
from collector.constants import (
    MAX_SERVICE_DATE,
    MIN_SERVICE_DATE,
    OFFICES,
    SECTIONS,
)
from collector.pipeline import (
    CollectionConfig,
    CollectionSummary,
    NewsCollectionPipeline,
    run_parallel_jobs,
)

SORT_LABELS: list[tuple[str, str]] = [
    ("정확도순", "relevance"),
    ("과거순", "oldest"),
    ("최신순", "latest"),
]


def _default_output_dir() -> Path:
    if getattr(sys, "frozen", False):
        return Path(sys.executable).resolve().parent / "output"
    return Path.cwd() / "output"


def _slugify(text: str) -> str:
    cleaned = re.sub(r"[^\w가-힣-]+", "_", text.strip())
    return cleaned.strip("_") or "articles"


def _parse_keywords(raw: str) -> list[str]:
    parts = [p.strip() for p in re.split(r"[,\n]+", raw) if p.strip()]
    seen: set[str] = set()
    unique: list[str] = []
    for p in parts:
        if p not in seen:
            seen.add(p)
            unique.append(p)
    return unique


def _parse_sample_days(raw: str) -> tuple[int, ...]:
    if not raw.strip():
        return ()
    days: set[int] = set()
    for token in re.split(r"[,\s]+", raw.strip()):
        if not token:
            continue
        val = int(token)
        if val < 1 or val > 31:
            raise ValueError(f"1~31 범위 밖: {val}")
        days.add(val)
    return tuple(sorted(days))


def _enable_windows_dpi_awareness() -> None:
    if sys.platform != "win32":
        return
    try:
        ctypes.windll.shcore.SetProcessDpiAwareness(1)
    except Exception:
        try:
            ctypes.windll.user32.SetProcessDPIAware()
        except Exception:
            pass


class QueueLogHandler(logging.Handler):
    """Forwards Python logging records into a thread-safe queue for tkinter."""

    def __init__(self, log_queue: queue.Queue[str]) -> None:
        super().__init__()
        self.log_queue = log_queue

    def emit(self, record: logging.LogRecord) -> None:
        try:
            msg = self.format(record)
            self.log_queue.put_nowait(msg)
        except Exception:
            pass


class CollectorApp:
    """Main tkinter application window."""

    def __init__(self, root: tk.Tk) -> None:
        self.root = root
        self.root.title("네이버 뉴스 라이브러리 수집기 (1920~1999)")
        self.root.geometry("860x790")
        self.root.minsize(760, 680)

        self.log_queue: queue.Queue[str] = queue.Queue()
        self.ui_queue: queue.Queue[tuple[str, Any]] = queue.Queue()
        self.stop_event: threading.Event | None = None
        self.worker_thread: threading.Thread | None = None
        self._job_progress: dict[str, dict[str, Any]] = {}

        self._configure_style()
        self._build_vars()
        self._build_ui()
        self._setup_logging()
        self._on_mode_change()

        self.root.protocol("WM_DELETE_WINDOW", self._on_close)
        self.root.after(100, self._poll_queues)

    def _configure_style(self) -> None:
        style = ttk.Style(self.root)
        for theme in ("vista", "xpnative", "clam"):
            if theme in style.theme_names():
                style.theme_use(theme)
                break
        default_font = ("맑은 고딕", 9)
        self.root.option_add("*Font", default_font)
        style.configure("Header.TLabel", font=("맑은 고딕", 13, "bold"))
        style.configure("SubHeader.TLabel", font=("맑은 고딕", 9), foreground="#555555")
        style.configure("TLabelframe.Label", font=("맑은 고딕", 9, "bold"))
        style.configure("Accent.TButton", font=("맑은 고딕", 9, "bold"))

    def _build_vars(self) -> None:
        self.mode_var = tk.StringVar(value="keyword")
        self.keyword_var = tk.StringVar(value="")
        self.start_date_var = tk.StringVar(value="1985-01-01")
        self.end_date_var = tk.StringVar(value="1985-01-31")

        self.office_choices = [("전체 언론사", "")] + [
            (f"{name} ({code})", code) for code, name in OFFICES.items()
        ]
        self.office_var = tk.StringVar(value=self.office_choices[0][0])

        self.section_choices = [("전체 섹션", "")] + [
            (f"{name} ({code})", code) for code, name in SECTIONS.items()
        ]
        self.section_var = tk.StringVar(value=self.section_choices[0][0])

        self.sort_var = tk.StringVar(value=SORT_LABELS[0][0])
        self.workers_var = tk.StringVar(value="2")
        self.sample_days_var = tk.StringVar(value="")
        self.max_articles_var = tk.StringVar(value="50")
        self.min_delay_var = tk.StringVar(value="1.0")
        self.max_delay_var = tk.StringVar(value="2.5")
        self.output_dir_var = tk.StringVar(value=str(_default_output_dir()))

        self.fmt_jsonl_var = tk.BooleanVar(value=True)
        self.fmt_csv_var = tk.BooleanVar(value=True)
        self.fmt_parquet_var = tk.BooleanVar(value=False)
        self.exclude_ads_var = tk.BooleanVar(value=True)
        self.resume_var = tk.BooleanVar(value=False)
        self.nfkc_var = tk.BooleanVar(value=False)

        self.status_var = tk.StringVar(value="대기 중 — 수집 모드와 조건을 선택한 뒤 시작하세요.")
        self.progress_var = tk.DoubleVar(value=0.0)

    def _build_ui(self) -> None:
        main = ttk.Frame(self.root, padding=14)
        main.pack(fill=tk.BOTH, expand=True)

        # Header
        header = ttk.Frame(main)
        header.pack(fill=tk.X, pady=(0, 8))
        ttk.Label(
            header,
            text="네이버 뉴스 라이브러리 과거 신문 수집기",
            style="Header.TLabel",
        ).pack(anchor=tk.W)
        ttk.Label(
            header,
            text="1920~1999년 동아·경향·매경·한겨레·조선 | 키워드 병렬 수집 & 검색어 없는 일자별 전체 수집 지원",
            style="SubHeader.TLabel",
        ).pack(anchor=tk.W, pady=(2, 0))

        # 1. Search Settings Frame
        search_frame = ttk.LabelFrame(main, text="1. 수집 모드 및 검색 조건", padding=10)
        search_frame.pack(fill=tk.X, pady=(0, 8))
        search_frame.columnconfigure(1, weight=1)
        search_frame.columnconfigure(3, weight=1)

        mode_row = ttk.Frame(search_frame)
        mode_row.grid(row=0, column=0, columnspan=4, sticky=tk.W, pady=(0, 6))
        ttk.Label(mode_row, text="수집 모드:").pack(side=tk.LEFT, padx=(0, 8))
        ttk.Radiobutton(
            mode_row,
            text="키워드 검색 (쉼표로 다중 키워드 병렬 수집)",
            value="keyword",
            variable=self.mode_var,
            command=self._on_mode_change,
        ).pack(side=tk.LEFT, padx=(0, 14))
        ttk.Radiobutton(
            mode_row,
            text="일자별 전체 수집 (검색어 없이 기간 전체)",
            value="date",
            variable=self.mode_var,
            command=self._on_mode_change,
        ).pack(side=tk.LEFT)

        ttk.Label(search_frame, text="키워드:").grid(row=1, column=0, sticky=tk.W, padx=(0, 6), pady=4)
        self.keyword_entry = ttk.Entry(search_frame, textvariable=self.keyword_var)
        self.keyword_entry.grid(row=1, column=1, columnspan=3, sticky=tk.EW, pady=4)
        self.keyword_entry.focus_set()

        self.keyword_hint = ttk.Label(
            search_frame,
            text="※ 여러 키워드를 쉼표(,)로 구분하면 키워드별 파일로 병렬 수집합니다. (예: 컴퓨터, 반도체, 마이컴)",
            style="SubHeader.TLabel",
        )
        self.keyword_hint.grid(row=2, column=1, columnspan=3, sticky=tk.W, pady=(0, 4))

        ttk.Label(search_frame, text="시작일:").grid(row=3, column=0, sticky=tk.W, padx=(0, 6), pady=4)
        ttk.Entry(search_frame, textvariable=self.start_date_var, width=16).grid(
            row=3, column=1, sticky=tk.W, pady=4
        )
        ttk.Label(search_frame, text="종료일:").grid(row=3, column=2, sticky=tk.W, padx=(14, 6), pady=4)
        ttk.Entry(search_frame, textvariable=self.end_date_var, width=16).grid(
            row=3, column=3, sticky=tk.W, pady=4
        )

        ttk.Label(search_frame, text="언론사:").grid(row=4, column=0, sticky=tk.W, padx=(0, 6), pady=4)
        ttk.Combobox(
            search_frame,
            textvariable=self.office_var,
            values=[label for label, _ in self.office_choices],
            state="readonly",
            width=20,
        ).grid(row=4, column=1, sticky=tk.W, pady=4)

        ttk.Label(search_frame, text="섹션:").grid(row=4, column=2, sticky=tk.W, padx=(14, 6), pady=4)
        ttk.Combobox(
            search_frame,
            textvariable=self.section_var,
            values=[label for label, _ in self.section_choices],
            state="readonly",
            width=20,
        ).grid(row=4, column=3, sticky=tk.W, pady=4)

        ttk.Label(search_frame, text="정렬:").grid(row=5, column=0, sticky=tk.W, padx=(0, 6), pady=4)
        self.sort_combo = ttk.Combobox(
            search_frame,
            textvariable=self.sort_var,
            values=[label for label, _ in SORT_LABELS],
            state="readonly",
            width=20,
        )
        self.sort_combo.grid(row=5, column=1, sticky=tk.W, pady=4)

        ttk.Label(search_frame, text="병렬 워커 수:").grid(
            row=5, column=2, sticky=tk.W, padx=(14, 6), pady=4
        )
        self.workers_spin = ttk.Spinbox(
            search_frame, from_=1, to=5, textvariable=self.workers_var, width=8
        )
        self.workers_spin.grid(row=5, column=3, sticky=tk.W, pady=4)

        ttk.Label(search_frame, text="매월 샘플링 일자:").grid(
            row=6, column=0, sticky=tk.W, padx=(0, 6), pady=4
        )
        sample_row = ttk.Frame(search_frame)
        sample_row.grid(row=6, column=1, columnspan=3, sticky=tk.EW, pady=4)
        self.sample_days_entry = ttk.Entry(
            sample_row, textvariable=self.sample_days_var, width=18
        )
        self.sample_days_entry.pack(side=tk.LEFT)
        ttk.Label(
            sample_row,
            text="  (일자별 모드 전용 · 쉼표 구분 예: 1 또는 1,15 / 빈칸=매일 수집)",
            style="SubHeader.TLabel",
        ).pack(side=tk.LEFT)

        # 2. Collection & Output Options Frame
        opt_frame = ttk.LabelFrame(main, text="2. 수집 및 저장 옵션", padding=10)
        opt_frame.pack(fill=tk.X, pady=(0, 8))
        opt_frame.columnconfigure(1, weight=1)

        row0 = ttk.Frame(opt_frame)
        row0.grid(row=0, column=0, columnspan=3, sticky=tk.EW, pady=3)
        ttk.Label(row0, text="최대 기사 수 (작업당, 빈칸=전체):").pack(side=tk.LEFT)
        ttk.Entry(row0, textvariable=self.max_articles_var, width=10).pack(
            side=tk.LEFT, padx=(6, 18)
        )
        ttk.Label(row0, text="공유 요청 간격(초):").pack(side=tk.LEFT)
        ttk.Entry(row0, textvariable=self.min_delay_var, width=6).pack(
            side=tk.LEFT, padx=(6, 4)
        )
        ttk.Label(row0, text="~").pack(side=tk.LEFT)
        ttk.Entry(row0, textvariable=self.max_delay_var, width=6).pack(
            side=tk.LEFT, padx=(4, 0)
        )

        ttk.Label(opt_frame, text="저장 폴더:").grid(row=1, column=0, sticky=tk.W, padx=(0, 6), pady=4)
        ttk.Entry(opt_frame, textvariable=self.output_dir_var).grid(
            row=1, column=1, sticky=tk.EW, pady=4
        )
        ttk.Button(opt_frame, text="찾아보기...", command=self._choose_output_dir).grid(
            row=1, column=2, padx=(6, 0), pady=4
        )

        row2 = ttk.Frame(opt_frame)
        row2.grid(row=2, column=0, columnspan=3, sticky=tk.W, pady=(4, 0))
        ttk.Label(row2, text="저장 형식:").pack(side=tk.LEFT, padx=(0, 6))
        ttk.Checkbutton(row2, text="JSONL", variable=self.fmt_jsonl_var).pack(
            side=tk.LEFT, padx=(0, 10)
        )
        ttk.Checkbutton(row2, text="CSV (Excel 호환)", variable=self.fmt_csv_var).pack(
            side=tk.LEFT, padx=(0, 10)
        )
        ttk.Checkbutton(row2, text="Parquet", variable=self.fmt_parquet_var).pack(
            side=tk.LEFT, padx=(0, 16)
        )
        ttk.Checkbutton(row2, text="광고 제외 (기사만)", variable=self.exclude_ads_var).pack(
            side=tk.LEFT, padx=(0, 10)
        )
        ttk.Checkbutton(row2, text="이어받기", variable=self.resume_var).pack(
            side=tk.LEFT, padx=(0, 10)
        )
        ttk.Checkbutton(row2, text="NFKC 정규화", variable=self.nfkc_var).pack(
            side=tk.LEFT
        )

        # 3. Action Buttons
        btn_bar = ttk.Frame(main)
        btn_bar.pack(fill=tk.X, pady=(2, 8))

        self.btn_count = ttk.Button(
            btn_bar, text="건수 미리 조회", command=self._start_count_query
        )
        self.btn_count.pack(side=tk.LEFT, padx=(0, 8))

        self.btn_start = ttk.Button(
            btn_bar,
            text="수집 시작",
            style="Accent.TButton",
            command=self._start_collection,
        )
        self.btn_start.pack(side=tk.LEFT, padx=(0, 8))

        self.btn_stop = ttk.Button(
            btn_bar,
            text="안전 중단 (저장)",
            command=self._stop_collection,
            state=tk.DISABLED,
        )
        self.btn_stop.pack(side=tk.LEFT, padx=(0, 8))

        ttk.Button(btn_bar, text="저장 폴더 열기", command=self._open_output_dir).pack(
            side=tk.RIGHT
        )
        ttk.Button(btn_bar, text="로그 지우기", command=self._clear_log).pack(
            side=tk.RIGHT, padx=(0, 8)
        )

        # 4. Progress Bar & Status
        prog_frame = ttk.Frame(main)
        prog_frame.pack(fill=tk.X, pady=(0, 8))
        ttk.Label(prog_frame, textvariable=self.status_var).pack(anchor=tk.W, pady=(0, 4))
        self.progressbar = ttk.Progressbar(
            prog_frame,
            variable=self.progress_var,
            maximum=100.0,
            mode="determinate",
        )
        self.progressbar.pack(fill=tk.X)

        # 5. Live Log Area
        log_frame = ttk.LabelFrame(main, text="실행 로그", padding=6)
        log_frame.pack(fill=tk.BOTH, expand=True)
        self.log_text = scrolledtext.ScrolledText(
            log_frame,
            wrap=tk.WORD,
            state=tk.DISABLED,
            font=("Consolas", 9),
            height=12,
        )
        self.log_text.pack(fill=tk.BOTH, expand=True)

        # Footer notice
        ttk.Label(
            main,
            text="※ 비상업적 순수 학술·연구 목적 전용입니다. 기사 저작권은 각 언론사에 있으며 원문 전체 재배포를 금합니다.",
            style="SubHeader.TLabel",
        ).pack(anchor=tk.W, pady=(6, 0))

    def _on_mode_change(self) -> None:
        is_keyword = self.mode_var.get() == "keyword"
        self.keyword_entry.configure(state=tk.NORMAL if is_keyword else tk.DISABLED)
        self.sort_combo.configure(state="readonly" if is_keyword else tk.DISABLED)
        self.workers_spin.configure(state=tk.NORMAL if is_keyword else tk.DISABLED)
        self.sample_days_entry.configure(state=tk.DISABLED if is_keyword else tk.NORMAL)
        if self.worker_thread is None or not self.worker_thread.is_alive():
            self.btn_count.configure(state=tk.NORMAL if is_keyword else tk.DISABLED)
        if is_keyword:
            self.keyword_hint.configure(
                text="※ 여러 키워드를 쉼표(,)로 구분하면 키워드별 파일로 병렬 수집합니다. (예: 컴퓨터, 반도체, 마이컴)"
            )
        else:
            self.keyword_hint.configure(
                text="※ 일자별 전체 수집 모드: 검색어 없이 시작일~종료일 사이 선택 언론사의 모든 기사를 수집합니다. (매월 N일 샘플링 가능)"
            )

    def _setup_logging(self) -> None:
        root_logger = logging.getLogger()
        root_logger.setLevel(logging.INFO)
        for h in list(root_logger.handlers):
            if isinstance(h, QueueLogHandler):
                root_logger.removeHandler(h)
        handler = QueueLogHandler(self.log_queue)
        handler.setFormatter(
            logging.Formatter("%(asctime)s [%(levelname)s] %(message)s", "%H:%M:%S")
        )
        root_logger.addHandler(handler)

    def _append_log(self, text: str) -> None:
        self.log_text.configure(state=tk.NORMAL)
        self.log_text.insert(tk.END, text + "\n")
        self.log_text.see(tk.END)
        self.log_text.configure(state=tk.DISABLED)

    def _clear_log(self) -> None:
        self.log_text.configure(state=tk.NORMAL)
        self.log_text.delete("1.0", tk.END)
        self.log_text.configure(state=tk.DISABLED)

    def _choose_output_dir(self) -> None:
        selected = filedialog.askdirectory(initialdir=self.output_dir_var.get() or ".")
        if selected:
            self.output_dir_var.set(selected)

    def _open_output_dir(self) -> None:
        path = Path(self.output_dir_var.get().strip() or _default_output_dir())
        path.mkdir(parents=True, exist_ok=True)
        if sys.platform == "win32":
            os.startfile(str(path))  # type: ignore[attr-defined]

    def _set_running(self, running: bool) -> None:
        state_idle = tk.DISABLED if running else tk.NORMAL
        state_run = tk.NORMAL if running else tk.DISABLED
        self.btn_start.configure(state=state_idle)
        if running:
            self.btn_count.configure(state=tk.DISABLED)
        else:
            self.btn_count.configure(
                state=tk.NORMAL if self.mode_var.get() == "keyword" else tk.DISABLED
            )
        self.btn_stop.configure(state=state_run)

    def _validate_inputs(self) -> dict[str, Any] | None:
        mode = self.mode_var.get()
        keywords = _parse_keywords(self.keyword_var.get()) if mode == "keyword" else []
        if mode == "keyword" and not keywords:
            messagebox.showwarning("입력 확인", "검색할 키워드를 1개 이상 입력해주세요.")
            self.keyword_entry.focus_set()
            return None

        start_date = self.start_date_var.get().strip()
        end_date = self.end_date_var.get().strip()
        try:
            sd = dt.date.fromisoformat(start_date)
            ed = dt.date.fromisoformat(end_date)
        except ValueError:
            messagebox.showwarning(
                "날짜 형식 오류", "날짜는 YYYY-MM-DD 형식으로 입력해주세요. (예: 1985-01-01)"
            )
            return None

        min_d = dt.date.fromisoformat(MIN_SERVICE_DATE)
        max_d = dt.date.fromisoformat(MAX_SERVICE_DATE)
        if sd < min_d or ed > max_d or sd > ed:
            messagebox.showwarning(
                "날짜 범위 오류",
                f"기간은 {MIN_SERVICE_DATE} ~ {MAX_SERVICE_DATE} 범위이며, 시작일이 종료일보다 빨라야 합니다.",
            )
            return None

        office_map = dict(self.office_choices)
        section_map = dict(self.section_choices)
        sort_map = dict(SORT_LABELS)
        office_id = office_map.get(self.office_var.get(), "")
        section_id = section_map.get(self.section_var.get(), "")
        sort_key = sort_map.get(self.sort_var.get(), "relevance")

        try:
            workers = int(self.workers_var.get().strip())
            if workers < 1 or workers > 5:
                raise ValueError
        except ValueError:
            messagebox.showwarning("입력 오류", "병렬 워커 수는 1 ~ 5 사이의 정수여야 합니다.")
            return None

        sample_days: tuple[int, ...] = ()
        if mode == "date":
            try:
                sample_days = _parse_sample_days(self.sample_days_var.get())
            except ValueError:
                messagebox.showwarning(
                    "입력 오류",
                    "매월 샘플링 일자는 1~31 사이의 숫자를 쉼표로 구분해 입력해주세요. (예: 1 또는 1,15)",
                )
                return None

        max_art_str = self.max_articles_var.get().strip()
        max_articles: int | None = None
        if max_art_str:
            try:
                max_articles = int(max_art_str)
                if max_articles <= 0:
                    raise ValueError
            except ValueError:
                messagebox.showwarning("입력 오류", "최대 기사 수는 양의 정수이거나 빈칸이어야 합니다.")
                return None

        try:
            min_delay = float(self.min_delay_var.get().strip())
            max_delay = float(self.max_delay_var.get().strip())
            if min_delay < 0 or max_delay < min_delay:
                raise ValueError
        except ValueError:
            messagebox.showwarning(
                "입력 오류", "요청 간격(초)은 0 이상의 숫자이며 최소 ≤ 최대여야 합니다."
            )
            return None

        formats: list[str] = []
        if self.fmt_jsonl_var.get():
            formats.append("jsonl")
        if self.fmt_csv_var.get():
            formats.append("csv")
        if self.fmt_parquet_var.get():
            formats.append("parquet")
        if not formats:
            messagebox.showwarning("저장 형식 확인", "최소 1개 이상의 저장 형식을 선택해주세요.")
            return None

        output_dir = Path(self.output_dir_var.get().strip() or _default_output_dir())
        return {
            "mode": mode,
            "keywords": keywords,
            "start_date": start_date,
            "end_date": end_date,
            "office_id": office_id,
            "section_id": section_id,
            "sort": sort_key,
            "workers": workers,
            "sample_days": sample_days,
            "max_articles": max_articles,
            "min_delay": min_delay,
            "max_delay": max_delay,
            "output_dir": output_dir,
            "formats": tuple(formats),
        }

    def _start_count_query(self) -> None:
        v = self._validate_inputs()
        if v is None or v["mode"] != "keyword":
            return

        self._set_running(True)
        self.btn_stop.configure(state=tk.DISABLED)
        self.progressbar.configure(mode="indeterminate")
        self.progressbar.start(12)
        self.status_var.set(
            f"언론사별 건수 조회 중... ({', '.join(v['keywords'])})"
        )

        def worker() -> None:
            try:
                client = NaverNewsLibraryClient(
                    min_delay=v["min_delay"], max_delay=v["max_delay"]
                )
                results: list[tuple[str, list[dict[str, Any]]]] = []
                for kw in v["keywords"]:
                    units = client.get_office_counts(
                        keyword=kw,
                        start_date=v["start_date"],
                        end_date=v["end_date"],
                    )
                    results.append((kw, units))
                self.ui_queue.put(
                    ("count_done", (v["start_date"], v["end_date"], results))
                )
            except Exception as exc:
                self.ui_queue.put(("error", str(exc)))

        self.worker_thread = threading.Thread(target=worker, daemon=True)
        self.worker_thread.start()

    def _start_collection(self) -> None:
        v = self._validate_inputs()
        if v is None:
            return

        date_tag = f"{v['start_date'].replace('-', '')}_{v['end_date'].replace('-', '')}"
        office_tag = f"_{v['office_id']}" if v["office_id"] else ""

        configs: list[CollectionConfig] = []
        if v["mode"] == "date":
            sample_days = v["sample_days"]
            sample_tag = (
                f"_d{'-'.join(str(d) for d in sample_days)}" if sample_days else ""
            )
            configs.append(
                CollectionConfig(
                    keyword="",
                    start_date=v["start_date"],
                    end_date=v["end_date"],
                    mode="date",
                    sample_days=sample_days,
                    office_id=v["office_id"],
                    section_id=v["section_id"],
                    max_articles=v["max_articles"],
                    min_delay=v["min_delay"],
                    max_delay=v["max_delay"],
                    exclude_ads=self.exclude_ads_var.get(),
                    normalize_unicode=self.nfkc_var.get(),
                    output_dir=v["output_dir"],
                    job_name=f"all_{date_tag}{sample_tag}{office_tag}",
                    formats=v["formats"],
                    resume=self.resume_var.get(),
                )
            )
        else:
            for kw in v["keywords"]:
                configs.append(
                    CollectionConfig(
                        keyword=kw,
                        start_date=v["start_date"],
                        end_date=v["end_date"],
                        mode="keyword",
                        office_id=v["office_id"],
                        section_id=v["section_id"],
                        sort=v["sort"],
                        max_articles=v["max_articles"],
                        min_delay=v["min_delay"],
                        max_delay=v["max_delay"],
                        exclude_ads=self.exclude_ads_var.get(),
                        normalize_unicode=self.nfkc_var.get(),
                        output_dir=v["output_dir"],
                        job_name=f"{_slugify(kw)}_{date_tag}{office_tag}",
                        formats=v["formats"],
                        resume=self.resume_var.get(),
                    )
                )

        self.stop_event = threading.Event()
        self._job_progress.clear()
        self._set_running(True)
        self.progressbar.configure(mode="indeterminate")
        self.progressbar.start(12)
        self.progress_var.set(0.0)
        if v["mode"] == "date":
            self.status_var.set("1단계: 일자별 전체 기사 ID 목록을 탐색 중입니다...")
        elif len(configs) > 1:
            self.status_var.set(
                f"병렬 수집 시작: {len(configs)}개 키워드 (워커 {min(v['workers'], len(configs))}개)..."
            )
        else:
            self.status_var.set("1단계: 검색 결과에서 기사 ID 목록을 탐색 중입니다...")

        def on_progress(info: dict[str, Any]) -> None:
            self.ui_queue.put(("progress", info))

        def worker() -> None:
            try:
                if len(configs) == 1:
                    pipeline = NewsCollectionPipeline(
                        configs[0],
                        stop_event=self.stop_event,
                        progress_callback=on_progress,
                    )
                    summaries = [pipeline.run()]
                else:
                    summaries = run_parallel_jobs(
                        configs,
                        max_workers=v["workers"],
                        stop_event=self.stop_event,
                        progress_callback=on_progress,
                    )
                self.ui_queue.put(("collect_done", summaries))
            except Exception as exc:
                logging.getLogger(__name__).exception("수집 중 예기치 못한 오류 발생")
                self.ui_queue.put(("error", str(exc)))

        self.worker_thread = threading.Thread(target=worker, daemon=True)
        self.worker_thread.start()

    def _stop_collection(self) -> None:
        if self.stop_event is not None:
            self.stop_event.set()
            self.btn_stop.configure(state=tk.DISABLED)
            self.status_var.set("안전 중단 요청됨 — 모든 워커 마무리 및 체크포인트 저장 중...")

    def _poll_queues(self) -> None:
        while True:
            try:
                msg = self.log_queue.get_nowait()
            except queue.Empty:
                break
            self._append_log(msg)

        while True:
            try:
                kind, payload = self.ui_queue.get_nowait()
            except queue.Empty:
                break
            self._handle_ui_event(kind, payload)

        self.root.after(100, self._poll_queues)

    def _handle_ui_event(self, kind: str, payload: Any) -> None:
        if kind == "progress":
            job_name = payload.get("job_name", "default")
            self._job_progress[job_name] = payload

            total_discovered = sum(p.get("discovered", 0) for p in self._job_progress.values())
            total_collected = sum(p.get("collected", 0) for p in self._job_progress.values())
            total_failed = sum(p.get("failed", 0) for p in self._job_progress.values())
            stage = payload.get("stage")

            if len(self._job_progress) > 1:
                if total_discovered > 0 and total_collected > 0:
                    self.progressbar.stop()
                    self.progressbar.configure(mode="determinate")
                    pct = min(100.0, (total_collected / total_discovered) * 100.0)
                    self.progress_var.set(pct)
                self.status_var.set(
                    f"[병렬 {len(self._job_progress)}개 작업] 탐색 {total_discovered:,}건 | 수집 {total_collected:,}건 | 실패 {total_failed}건"
                )
            elif stage == "discover":
                page = payload.get("page", 0)
                total_pages = payload.get("total_pages", 0)
                cur_date = payload.get("current_date")
                if cur_date:
                    cur_office = payload.get("current_office", "")
                    self.status_var.set(
                        f"[1단계 일자별 탐색] {cur_date} {cur_office} ({page}/{total_pages}) | 확보 ID: {total_discovered:,}건"
                    )
                else:
                    matched = payload.get("total_matched", 0)
                    self.status_var.set(
                        f"[1단계 탐색] 전체 {matched:,}건 | 페이지 {page}/{total_pages} | 확보 ID: {total_discovered:,}건"
                    )
            elif stage == "fetch":
                self.progressbar.stop()
                self.progressbar.configure(mode="determinate")
                total = max(payload.get("total", 1), 1)
                pct = min(100.0, (total_collected / total) * 100.0)
                self.progress_var.set(pct)
                last_title = payload.get("last_title", "")
                suffix = f" — {last_title[:28]}" if last_title else ""
                self.status_var.set(
                    f"[2단계 본문 수집] {total_collected:,}/{total:,}건 ({pct:.1f}%) | 실패 {total_failed}건{suffix}"
                )
            elif stage == "export":
                self.status_var.set("[3단계 저장] 결과 파일 내보내는 중...")

        elif kind == "count_done":
            self.progressbar.stop()
            self.progressbar.configure(mode="determinate")
            self.progress_var.set(100.0)
            self._set_running(False)
            start_date, end_date, results = payload
            lines = [f"[건수 조회 결과] 기간: {start_date} ~ {end_date}"]
            grand_total = 0
            for kw, units in results:
                kw_total = 0
                lines.append(f"\n▶ 키워드: '{kw}'")
                for item in units:
                    oid = str(item.get("officeId", ""))
                    name = item.get("officeName") or OFFICES.get(oid, oid or "기타")
                    cnt = int(item.get("articleCount") or 0)
                    kw_total += cnt
                    lines.append(f"  • {name}: {cnt:,}건")
                lines.append(f"  ⇒ 소계: {kw_total:,}건")
                grand_total += kw_total
            report = "\n".join(lines)
            self._append_log(report)
            self.status_var.set(f"건수 조회 완료 — 전체 합계 {grand_total:,}건")
            messagebox.showinfo("검색 건수 조회", report)

        elif kind == "collect_done":
            self.progressbar.stop()
            self.progressbar.configure(mode="determinate")
            self._set_running(False)
            summaries: list[CollectionSummary] = payload
            any_interrupted = any(s.interrupted for s in summaries)
            if not any_interrupted:
                self.progress_var.set(100.0)

            total_collected = sum(s.collected_count for s in summaries)
            total_failed = sum(s.failed_count for s in summaries)
            status_label = "안전 중단됨 (이어받기 가능)" if any_interrupted else "수집 완료"
            self.status_var.set(
                f"{status_label} — 총 {len(summaries)}개 작업 | 수집 {total_collected:,}건 / 실패 {total_failed:,}건"
            )

            detail_lines: list[str] = []
            for s in summaries:
                title = "일자별 전체" if s.mode == "date" else f"키워드 '{s.keyword}'"
                detail_lines.append(
                    f"[{title}] 탐색 {s.discovered_count:,}건 / 수집 {s.collected_count:,}건 / 실패 {s.failed_count:,}건"
                )
                for p in s.output_files:
                    detail_lines.append(f"  • {p.name}")
            messagebox.showinfo(status_label, "\n".join(detail_lines))

        elif kind == "error":
            self.progressbar.stop()
            self.progressbar.configure(mode="determinate")
            self._set_running(False)
            self.status_var.set("오류 발생 — 로그를 확인해주세요.")
            messagebox.showerror("오류", str(payload))

    def _on_close(self) -> None:
        if self.worker_thread is not None and self.worker_thread.is_alive():
            if not messagebox.askyesno(
                "종료 확인",
                "수집이 진행 중입니다. 현재 진행 상태를 체크포인트에 저장하고 종료할까요?",
            ):
                return
            if self.stop_event is not None:
                self.stop_event.set()
            self.worker_thread.join(timeout=3.0)
        self.root.destroy()


def main() -> None:
    _enable_windows_dpi_awareness()
    root = tk.Tk()
    CollectorApp(root)
    root.mainloop()


if __name__ == "__main__":
    main()
