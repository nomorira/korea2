"""
universe.py — KOSPI 시가총액 상위 20 종목 정의

환경변수 KIS_SYMBOLS 로 쉼표 구분 Override 가능.
"""
from __future__ import annotations

import os

# KOSPI 주요 종목 (2026년 2월 기준)
KOSPI_TOP20: list[str] = [
    "005930",  # 삼성전자
    "000660",  # SK하이닉스
    "373220",  # LG에너지솔루션
    "207940",  # 삼성바이오로직스
    "005380",  # 현대차
    "068270",  # 셀트리온
    "005490",  # POSCO홀딩스
    "000270",  # 기아
    "035420",  # NAVER
    "105560",  # KB금융
    "055550",  # 신한지주
    "032830",  # 삼성생명
    "000810",  # 삼성화재
    "012330",  # 현대모비스
    "028260",  # 삼성물산
    "035720",  # 카카오
    "066570",  # LG전자
    "003550",  # LG
    "086790",  # 하나금융지주
    "018260",  # 삼성에스디에스
    "402340",  # SK스퀘어
    "012450",  # 한화에어로스페이스
    "034020",  # 두산에너빌리티
]


def get_symbols() -> list[str]:
    """
    종목 리스트 반환.

    환경변수 KIS_SYMBOLS 가 설정되어 있으면 해당 값으로 Override.
    예) KIS_SYMBOLS=005930,000660,035420
    """
    raw = os.environ.get("KIS_SYMBOLS", "")
    if raw.strip():
        symbols = [s.strip() for s in raw.split(",") if s.strip()]
        if symbols:
            return symbols
    return KOSPI_TOP20
