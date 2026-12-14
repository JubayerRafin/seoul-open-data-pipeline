"""Deterministic synthetic ridership with the exact OpenAPI schema.

Why it exists: the pipeline, its tests, CI and the benchmarks must run anywhere,
including machines that cannot reach the Seoul portal and before you have an API
key. The numbers are made up but shaped like real ridership (weekday commute peaks,
weekend and holiday drops, a few very busy hubs), so the models, tests and the
dashboard behave as they would on real data. Everything built from it is labelled
"synthetic" in the warehouse and on the dashboard.
"""

from __future__ import annotations

import hashlib
import math
import random
from datetime import date, timedelta

import holidays

from seoul_pipeline.sources import DayExtract

# A sample of real line/station names, so the dashboard reads naturally.
NAMED_STATIONS: dict[str, list[str]] = {
    "1호선": ["서울역", "시청", "종각", "종로3가", "종로5가", "동대문", "신설동", "제기동", "청량리", "동묘앞"],
    "2호선": [
        "강남",
        "역삼",
        "선릉",
        "삼성",
        "종합운동장",
        "잠실",
        "건대입구",
        "성수",
        "왕십리",
        "을지로입구",
        "시청",
        "충정로",
        "신촌",
        "홍대입구",
        "합정",
        "당산",
        "영등포구청",
        "신도림",
        "구로디지털단지",
        "신림",
        "서울대입구",
        "낙성대",
        "사당",
        "방배",
        "서초",
        "교대",
    ],
    "3호선": [
        "고속터미널",
        "교대",
        "양재",
        "도곡",
        "대치",
        "학여울",
        "수서",
        "가락시장",
        "경찰병원",
        "오금",
        "압구정",
        "신사",
        "잠원",
        "옥수",
        "약수",
        "충무로",
        "을지로3가",
        "종로3가",
        "안국",
        "경복궁",
    ],
    "4호선": [
        "사당",
        "총신대입구(이수)",
        "동작",
        "이촌",
        "신용산",
        "삼각지",
        "숙대입구",
        "서울역",
        "회현",
        "명동",
        "충무로",
        "동대문역사문화공원",
        "혜화",
        "한성대입구",
        "성신여대입구",
        "미아사거리",
        "수유",
        "쌍문",
        "창동",
        "노원",
    ],
    "5호선": [
        "광화문",
        "여의도",
        "여의나루",
        "마포",
        "공덕",
        "애오개",
        "충정로",
        "서대문",
        "종로3가",
        "을지로4가",
        "왕십리",
        "군자",
        "천호",
        "강동",
        "길동",
        "굽은다리",
        "명일",
        "고덕",
        "상일동",
        "까치산",
    ],
    "6호선": [
        "응암",
        "역촌",
        "불광",
        "독바위",
        "연신내",
        "구산",
        "새절",
        "증산",
        "디지털미디어시티",
        "월드컵경기장",
        "망원",
        "합정",
        "상수",
        "광흥창",
        "대흥",
        "공덕",
        "효창공원앞",
        "삼각지",
        "녹사평",
        "이태원",
    ],
    "7호선": [
        "장암",
        "도봉산",
        "수락산",
        "마들",
        "노원",
        "중계",
        "하계",
        "공릉",
        "태릉입구",
        "먹골",
        "중화",
        "상봉",
        "면목",
        "사가정",
        "용마산",
        "중곡",
        "군자",
        "어린이대공원",
        "건대입구",
        "강남구청",
    ],
    "8호선": [
        "암사",
        "천호",
        "강동구청",
        "몽촌토성",
        "잠실",
        "석촌",
        "송파",
        "가락시장",
        "문정",
        "장지",
        "복정",
        "산성",
    ],
    "9호선": [
        "개화",
        "김포공항",
        "공항시장",
        "신방화",
        "마곡나루",
        "양천향교",
        "가양",
        "증미",
        "등촌",
        "염창",
        "당산",
        "국회의사당",
        "여의도",
        "노량진",
        "흑석",
        "동작",
        "고속터미널",
        "신논현",
        "선정릉",
        "봉은사",
    ],
}
OTHER_LINES = ["경부선", "경인선", "경원선", "분당선", "경의선", "중앙선", "공항철도 1호선", "우이신설선", "신림선"]
HUB_STATIONS = {
    "강남",
    "잠실",
    "홍대입구",
    "서울역",
    "고속터미널",
    "신림",
    "구로디지털단지",
    "사당",
    "삼성",
    "선릉",
    "역삼",
    "신도림",
    "여의도",
    "건대입구",
    "왕십리",
}

TOTAL_STATIONS = 600  # a real day has roughly 600 line/station rows
KR_HOLIDAYS = holidays.country_holidays("KR", years=range(2015, 2031))
BIG_HOLIDAY_WORDS = ("설날", "추석", "Lunar", "Chuseok")


def _seed(*parts: object) -> int:
    return int(hashlib.sha256("|".join(map(str, parts)).encode()).hexdigest()[:12], 16)


def station_catalog() -> list[tuple[str, str, float]]:
    """(line, station, base daily boardings) for every synthetic station, always the same."""
    rng = random.Random(_seed("catalog"))
    catalog: list[tuple[str, str, float]] = []
    for line, stations in NAMED_STATIONS.items():
        for station in stations:
            base = rng.lognormvariate(math.log(14_000), 0.55)
            if station in HUB_STATIONS:
                base *= rng.uniform(3.0, 6.0)
            catalog.append((line, station, base))
    i = 0
    while len(catalog) < TOTAL_STATIONS:
        i += 1
        line = OTHER_LINES[i % len(OTHER_LINES)]
        catalog.append((line, f"가상역{i:03d}", rng.lognormvariate(math.log(6_000), 0.8)))
    return catalog


def day_factor(day: date) -> float:
    """How busy a day is compared with an ordinary weekday."""
    name = KR_HOLIDAYS.get(day)
    if name:
        return 0.38 if any(w in name for w in BIG_HOLIDAY_WORDS) else 0.52
    weekday = day.weekday()
    factor = {4: 1.04, 5: 0.71, 6: 0.54}.get(weekday, 1.0)
    season = 1.0 - 0.05 * math.cos(2 * math.pi * (day.timetuple().tm_yday - 15) / 365)  # quieter mid-winter
    if day.month == 8:
        factor *= 0.94  # summer holidays
    return factor * season


def generate_day(use_date: date, registered_lag_days: int = 3) -> DayExtract:
    rng = random.Random(_seed("day", use_date.isoformat()))
    factor = day_factor(use_date)
    registered = (use_date + timedelta(days=registered_lag_days)).strftime("%Y%m%d")
    records = []
    for line, station, base in station_catalog():
        boardings = max(0, round(base * factor * rng.gauss(1.0, 0.06)))
        alightings = max(0, round(boardings * rng.gauss(1.0, 0.05)))
        records.append(
            {
                "USE_YMD": use_date.strftime("%Y%m%d"),
                "SBWY_ROUT_LN_NM": line,
                "SBWY_STNS_NM": station,
                "GTON_TNOPE": boardings,
                "GTOFF_TNOPE": alightings,
                "REG_YMDT": registered,
            }
        )
    return DayExtract(use_date=use_date, source="synthetic", records=records, expected_rows=len(records))
