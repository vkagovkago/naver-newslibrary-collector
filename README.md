# 네이버 뉴스 라이브러리(1920~1999) 신문 기사 수집기

네이버 뉴스 라이브러리(`newslibrary.naver.com`)의 내부 JSON API를 직접 호출하여, 과거 신문 기사(동아일보, 경향신문, 매일경제, 한겨레, 조선일보)의 **메타데이터 및 OCR 원문 텍스트**를 학술·연구용 말뭉치(JSONL / CSV / Parquet)로 수집하는 파이프라인입니다.

> **주의 (저작권 및 이용약관)**  
> 네이버 뉴스 라이브러리의 기사 원문 저작권은 각 언론사에 있습니다. 본 도구는 **비상업적 순수 학술·연구 목적**으로만 사용해야 하며, 수집한 원문 데이터 전체를 외부에 재배포하지 마세요.

---

## 주요 기능

1. **내부 JSON API 직접 호출 (빠르고 안정적)**
   - 1단계: `/api/search/article/json`을 페이지네이션하여 기간·언론사·섹션·키워드 조건에 맞는 `articleId` 목록 확보
   - 2단계: `/api/article/detail/json`으로 각 기사의 전체 OCR 본문, 한자 독음 변환본, 부제, 지면 좌표(`articleOutline`) 수집
2. **한자·OCR 텍스트 정규화**
   - `content`: HTML 태그 제거 및 줄바꿈 정리된 원문 OCR 텍스트 (한자 유지)
   - `content_annotated`: 한자+한글 병기 텍스트 (예: `韓国(한국)첨단産業(산업)`)
   - `content_hangul`: 네이버 내부 한자 독음 데이터를 활용해 한자를 한글로 치환한 텍스트 (예: `한국첨단산업`)
3. **속도 제한 및 체크포인트(이어받기)**
   - 기본 `1.0 ~ 2.5초` 랜덤 지연(`--min-delay`, `--max-delay`) 및 일시 오류 자동 재시도
   - HTTP 403/429 또는 CAPTCHA 감지 시 즉시 안전 중단
   - 매 기사 수집마다 `*.checkpoint.json`과 `*.jsonl`에 실시간 저장 → 중단 후 `--resume`으로 이어받기 가능
4. **다양한 말뭉치 포맷 지원**
   - `JSONL` (기본, 크래시 안전 스트리밍 저장)
   - `CSV` (UTF-8 BOM 인코딩으로 Excel에서 한글 깨짐 방지)
   - `Parquet` (`pandas`, `pyarrow` 설치 시 지원)

---

## 설치

```bash
pip install -r requirements.txt
```

Parquet 출력이 필요한 경우:
```bash
pip install pandas pyarrow
```

---

## 사용법

### 1. 지원 언론사 / 섹션 / 정렬 옵션 확인
```bash
python main.py --list-options
```

### 2. 언론사별 검색 건수 미리 확인 (`--count-only`)
```bash
python main.py --keyword "컴퓨터" --start-date 1980-01-01 --end-date 1989-12-31 --count-only
```

### 3. 기사 수집 실행 (샘플 20건 테스트)
```bash
python main.py --keyword "컴퓨터" --start-date 1985-01-01 --end-date 1985-12-31 --max-articles 20
```

### 4. 특정 언론사·섹션 지정 및 정렬 수집
```bash
python main.py --keyword "민주화" --start-date 1987-01-01 --end-date 1987-12-31 --office 동아일보 --section 정치 --sort oldest --formats jsonl csv
```

### 5. 중단된 작업 이어받기 (`--resume`)
`Ctrl+C`로 중단했거나 네트워크/제한으로 멈춘 경우, **동일한 조건에 `--resume`만 추가**하면 이미 수집한 기사를 건너뛰고 이어서 수집합니다.
```bash
python main.py --keyword "컴퓨터" --start-date 1985-01-01 --end-date 1985-12-31 --resume
```

---

## 출력 스키마 (JSONL / CSV / Parquet)

| 필드명 | 설명 |
|---|---|
| `article_id` | 기사 고유 ID |
| `keyword` | 검색에 사용한 키워드 |
| `office_id`, `office_name` | 언론사 코드 및 이름 (`00020` / `동아일보` 등) |
| `publish_date` | 발행일 (`YYYY-MM-DD`) |
| `page_no`, `print_no`, `edit_no` | 지면 번호, 호수, 판수 |
| `section_codes`, `section_names` | 섹션 코드 및 이름 (`경제`, `정치`, `사회` 등) |
| `entity_type`, `article_genre` | 개체 유형(`기사` 등), 장르(`뉴스`, `사설`, `기획/연재` 등) |
| `chinese_char_yn` | 한자 포함 여부 (`true`/`false`) |
| `title`, `title_annotated`, `title_hangul` | 제목 (원문 / 한자병기 / 한글변환) |
| `subtitles` | 부제목 목록 |
| `content`, `content_annotated`, `content_hangul` | 본문 OCR (원문 / 한자병기 / 한글변환) |
| `article_outline` | 지면 내 기사 영역 좌표(Bounding Box) |
| `viewer_url` | 네이버 뉴스 라이브러리 지면 뷰어 바로가기 URL |

---

## 프로젝트 구조

```text
├── main.py                  # CLI 진입점
├── requirements.txt         # 의존성 목록
├── README.md                # 사용 설명서
├── collector/
│   ├── __init__.py
│   ├── constants.py         # API URL, 언론사/섹션/장르 코드 테이블
│   ├── client.py            # Rate Limit, 재시도, 차단 감지 HTTP 클라이언트
│   ├── normalizer.py        # HTML/OCR 정제 및 한자->한글 변환기
│   ├── checkpoint.py        # 원자적 JSON 체크포인트 관리
│   ├── storage.py           # JSONL / CSV / Parquet 저장 모듈
│   └── pipeline.py          # 3단계 수집 파이프라인 (탐색 -> 상세수집 -> 내보내기)
└── tests/
    └── test_collector.py    # 단위 테스트
```
