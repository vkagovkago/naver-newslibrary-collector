"""Constants and code tables for Naver News Library (newslibrary.naver.com).

Code tables are sourced directly from https://newslibrary.naver.com/etc/script.naver.
"""

BASE_URL = "https://newslibrary.naver.com"

SEARCH_PAGE_URL = f"{BASE_URL}/search/searchByKeyword.naver"
DATE_SEARCH_PAGE_URL = f"{BASE_URL}/search/searchByDate.naver"
VIEWER_PAGE_URL = f"{BASE_URL}/viewer/index.naver"

API_SEARCH_ARTICLE = f"{BASE_URL}/api/search/article/json"
API_SEARCH_COUNT_BY_OFFICE = f"{BASE_URL}/api/search/countByOffice/json"
API_SEARCH_COUNT_BY_SECTION = f"{BASE_URL}/api/search/countBySection/json"
API_ARTICLE_LIST_BY_DATE = f"{BASE_URL}/api/article/list/json"
API_ARTICLE_DETAIL = f"{BASE_URL}/api/article/detail/json"

# Bitmasks used by Naver News Library internal APIs to select returned fields.
SEARCH_DETAIL_CODE = "11111000010000011100011011000100111100100101"
DATE_LIST_DETAIL_CODE = "11111000010000011100011000000100111100100101"
ARTICLE_DETAIL_CODE = "11111111111111111111111111111111111111111111"

AD_ENTITY_TYPES: frozenset[str] = frozenset({"01100", "01200", "01300", "01400"})
AD_SECTION_CODE = "138"

MIN_SERVICE_DATE = "1920-01-01"
MAX_SERVICE_DATE = "1999-12-31"

OFFICES: dict[str, str] = {
    "00009": "매일경제",
    "00020": "동아일보",
    "00023": "조선일보",
    "00028": "한겨레",
    "00032": "경향신문",
}

# Earliest publication (founding) dates per newspaper in Naver News Library.
# Dates strictly before these have 0 articles and can be skipped without API calls.
OFFICE_FOUNDING_DATES: dict[str, str] = {
    "00023": "1920-03-05",  # 조선일보
    "00020": "1920-04-01",  # 동아일보
    "00032": "1946-10-06",  # 경향신문
    "00009": "1966-03-24",  # 매일경제
    "00028": "1988-05-15",  # 한겨레
}

OFFICE_NAME_TO_ID: dict[str, str] = {name: code for code, name in OFFICES.items()}

SECTIONS: dict[str, str] = {
    "100": "정치",
    "101": "경제",
    "102": "사회",
    "103": "생활/문화",
    "105": "IT/과학",
    "106": "연예",
    "107": "스포츠",
    "138": "광고",
    "111": "기타",
}

SECTION_NAME_TO_ID: dict[str, str] = {name: code for code, name in SECTIONS.items()}

ENTITIES: dict[str, str] = {
    "00000": "기타",
    "00100": "기사",
    "00200": "소설",
    "00300": "시",
    "00400": "사진",
    "00500": "만평",
    "00600": "만화",
    "00700": "날씨",
    "00800": "표",
    "00900": "휘호",
    "01000": "서화",
    "01100": "돌출광고",
    "01200": "전단광고",
    "01300": "소형광고",
    "01400": "광고군집",
    "01500": "그래픽",
}

GENRES: dict[str, str] = {
    "00101": "뉴스",
    "00102": "사설",
    "00104": "사고",
    "00105": "발표 명단",
    "00106": "텍스트",
    "00107": "인터뷰",
    "00108": "기획/연재",
    "00109": "통계",
    "00110": "사망",
    "00111": "가십",
    "00113": "프로필",
    "00114": "용어해설",
    "00115": "칼럼/논단",
    "00116": "좌담/대담",
}

SORT_ORDERS: dict[str, str] = {
    "relevance": "00010",  # 정확도순
    "oldest": "00020",     # 과거순
    "latest": "00030",     # 최신순
}


def resolve_office_id(value: str) -> str:
    """Resolve a newspaper name (e.g. '동아일보') or office code (e.g. '00020')."""
    v = value.strip()
    if v in OFFICES:
        return v
    if v in OFFICE_NAME_TO_ID:
        return OFFICE_NAME_TO_ID[v]
    valid = ", ".join(f"{name}({code})" for code, name in OFFICES.items())
    raise ValueError(f"지원하지 않는 언론사입니다: '{value}'. 사용 가능: {valid}")


def resolve_section_id(value: str) -> str:
    """Resolve a section name (e.g. '경제') or section code (e.g. '101')."""
    v = value.strip()
    if v in SECTIONS:
        return v
    if v in SECTION_NAME_TO_ID:
        return SECTION_NAME_TO_ID[v]
    valid = ", ".join(f"{name}({code})" for code, name in SECTIONS.items())
    raise ValueError(f"지원하지 않는 섹션입니다: '{value}'. 사용 가능: {valid}")
