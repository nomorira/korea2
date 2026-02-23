"""
collector.py — KIS WebSocket 데이터 수집기 (Lean 버전)

기존 trading_system.py에서 데이터 수집 관련 코드만 추출.
추론/거래/분석 기능 완전 제거.

포함:
  - KISWebSocketClient (기저 클래스)
  - UnifiedCollector (Tick + Depth 수집)
  - BinAggregator (1초 Bin 집계)
  - SnapshotStore (SQLite 저장)
  - MarketHoursGuard (장 시간 감시)
  - BinSnapshot (데이터 구조)
"""
from __future__ import annotations

import asyncio
import datetime
import json
import logging
import os
import sqlite3
import sys
import time
from abc import ABC, abstractmethod
from collections import deque
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

import aiohttp
import websockets
from dotenv import load_dotenv

# ---------------------------------------------------------------------------
# 상수
# ---------------------------------------------------------------------------
_KST = datetime.timezone(datetime.timedelta(hours=9))

# KIS WebSocket TR ID
TR_ID_TICK_DATA = "H0STCNT0"
TR_ID_DEPTH_DATA = "H0STASP0"

# KIS REST API 엔드포인트
_KIS_REAL_BASE = "https://openapi.koreainvestment.com:9443"
_KIS_VTS_BASE = "https://openapivts.koreainvestment.com:29443"

# 장 영업 시간 (KST 초 기준)
MARKET_OPEN_SEC = 9 * 3600             # 09:00
MARKET_CLOSE_SEC = 15 * 3600 + 30 * 60  # 15:30

# 연속 Empty Bin 임계값 (장외 시 종료용)
EMPTY_BIN_STOP_THRESHOLD = 600  # 10분 (초 단위 빈이므로)

STOP_SENTINEL = "__STOP__"

# ---------------------------------------------------------------------------
# 로거
# ---------------------------------------------------------------------------

def get_logger(name: str, level: str = "INFO") -> logging.Logger:
    logger = logging.getLogger(name)
    if logger.handlers:
        return logger
    logger.setLevel(getattr(logging, level.upper(), logging.INFO))

    fmt = logging.Formatter(
        fmt="%(asctime)s.%(msecs)03d [%(levelname)s] %(name)s: %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    ch = logging.StreamHandler(sys.stdout)
    ch.setFormatter(fmt)
    logger.addHandler(ch)

    log_dir = Path(os.environ.get("LOG_DIR", "logs"))
    log_dir.mkdir(parents=True, exist_ok=True)
    fh = logging.FileHandler(log_dir / "collector.log", encoding="utf-8")
    fh.setFormatter(fmt)
    logger.addHandler(fh)

    logger.propagate = False
    return logger


# ---------------------------------------------------------------------------
# 설정 로드
# ---------------------------------------------------------------------------

def load_settings() -> dict:
    load_dotenv()
    required = ["KIS_APP_KEY", "KIS_APP_SECRET", "KIS_WS_URL"]
    missing = [k for k in required if not os.environ.get(k)]
    if missing:
        raise EnvironmentError(f"필수 환경 변수 누락: {missing}")

    return {
        "app_key": os.environ["KIS_APP_KEY"],
        "app_secret": os.environ["KIS_APP_SECRET"],
        "ws_url": os.environ["KIS_WS_URL"],
        "db_path": os.environ.get("DB_PATH", "data/snapshots.db"),
        "log_level": os.environ.get("LOG_LEVEL", "INFO"),
        "dry_run": os.environ.get("DRY_RUN", "false").lower() == "true",
    }


# ---------------------------------------------------------------------------
# 데이터 구조
# ---------------------------------------------------------------------------

@dataclass
class BinSnapshot:
    ts: int                      # epoch_ns (Bin 시작 시각, UTC)
    symbol: str
    open_price: float
    high_price: float
    low_price: float
    close_price: float
    total_volume: int
    buy_volume: int
    sell_volume: int
    net_delta: int
    volume_imbalance: float
    trade_count: int
    trade_intensity: float
    spread: float
    mid_flag: bool
    empty_bin: bool = False
    latency_flag: bool = False
    close_latency_us: int = 0
    depth_imbalance_l1: float = 0.0
    depth_imbalance_l5: float = 0.0
    depth_imbalance_total: float = 0.0
    depth_vol_delta: float = 0.0


# ---------------------------------------------------------------------------
# 장 시간 감시
# ---------------------------------------------------------------------------

class MarketHoursGuard:
    """
    한국 장 영업 시간 (09:00~15:30 KST, 평일) 감시.

    is_market_open() 으로 현재 장 중 여부 확인.
    wait_for_open() 으로 다음 장 시작까지 비동기 대기.
    """

    def __init__(self, logger: logging.Logger | None = None):
        self._logger = logger or get_logger("MarketHoursGuard")

    @staticmethod
    def _now_kst() -> datetime.datetime:
        return datetime.datetime.now(_KST)

    def is_market_open(self) -> bool:
        """현재가 장 영업 시간인지 반환."""
        now = self._now_kst()
        if now.weekday() >= 5:  # 토(5), 일(6)
            return False
        sec = now.hour * 3600 + now.minute * 60 + now.second
        return MARKET_OPEN_SEC <= sec < MARKET_CLOSE_SEC

    def seconds_to_open(self) -> float:
        """다음 장 시작까지 남은 초 반환 (이미 열려 있으면 0)."""
        now = self._now_kst()
        if self.is_market_open():
            return 0.0

        # 오늘 장 시작 시각 계산
        today_open = now.replace(
            hour=9, minute=0, second=0, microsecond=0
        )
        if now.weekday() >= 5 or now >= today_open.replace(hour=15, minute=30):
            # 주말이거나 장 마감 후 → 다음 평일 09:00 계산
            days_ahead = 1
            while True:
                next_day = now + datetime.timedelta(days=days_ahead)
                if next_day.weekday() < 5:
                    break
                days_ahead += 1
            next_open = next_day.replace(
                hour=9, minute=0, second=0, microsecond=0
            )
        else:
            next_open = today_open

        delta = (next_open - now).total_seconds()
        return max(0.0, delta)

    def seconds_to_close(self) -> float:
        """장 마감까지 남은 초 반환 (장외이면 0)."""
        if not self.is_market_open():
            return 0.0
        now = self._now_kst()
        close = now.replace(hour=15, minute=30, second=0, microsecond=0)
        return max(0.0, (close - now).total_seconds())

    async def wait_for_open(self) -> None:
        """장 시작까지 Sleep. 이미 열려 있으면 즉시 반환."""
        secs = self.seconds_to_open()
        if secs <= 0:
            return
        self._logger.info(
            "장 외 시간. 다음 장 시작까지 %.0f분 대기...",
            secs / 60,
        )
        await asyncio.sleep(secs)


# ---------------------------------------------------------------------------
# KIS WebSocket 기저 클래스
# ---------------------------------------------------------------------------

class KISWebSocketClient(ABC):
    def __init__(self, name: str, config: dict) -> None:
        self._name = name
        self._config = config
        self._logger = get_logger(name, config.get("log_level", "INFO"))
        self._approval_key: str = ""
        self._last_approval_refresh: float = 0.0
        self._stop_event = asyncio.Event()

    async def run(self) -> None:
        """메인 루프: 토큰 로드 및 재연결 관리."""
        await self._refresh_approval_key()

        wait = 1
        fail_count = 0
        max_wait = self._config.get("ws_max_wait", 60)
        max_fail = self._config.get("ws_max_fail", 100)

        while not self._stop_event.is_set():
            # 12시간마다 Approval Key 갱신
            if time.time() - self._last_approval_refresh > 12 * 3600:
                await self._refresh_approval_key()

            try:
                await self._connect_and_process()
                wait = 1
                fail_count = 0
            except Exception as e:
                fail_count += 1
                self._logger.error(
                    "[%s] 연결 오류 (시도 %d): %s", self._name, fail_count, e
                )
                if fail_count >= max_fail:
                    self._logger.critical("[%s] 연속 실패로 인한 중단", self._name)
                    break
                await asyncio.sleep(wait)
                wait = min(wait * 2, max_wait)

    async def _refresh_approval_key(self) -> None:
        is_vts = "vts" in self._config["ws_url"]
        base_url = _KIS_VTS_BASE if is_vts else _KIS_REAL_BASE
        url = f"{base_url}/oauth2/Approval"
        body = {
            "grant_type": "client_credentials",
            "appkey": self._config["app_key"],
            "secretkey": self._config["app_secret"],
        }
        try:
            async with aiohttp.ClientSession() as session:
                async with session.post(url, json=body) as resp:
                    if resp.status == 200:
                        data = await resp.json()
                        self._approval_key = data.get("approval_key", "")
                        self._last_approval_refresh = time.time()
                        self._logger.info("[%s] Approval Key 갱신 완료", self._name)
                    else:
                        text = await resp.text()
                        self._logger.error(
                            "[%s] Approval Key 발급 실패: %d, %s",
                            self._name, resp.status, text,
                        )
        except Exception as e:
            self._logger.error("[%s] 토큰 갱신 중 예외: %s", self._name, e)

    async def _connect_and_process(self) -> None:
        ws_url = self._config["ws_url"]
        self._logger.info("[%s] Connecting to %s", self._name, ws_url)

        async with websockets.connect(ws_url) as ws:
            for msg in self.get_subscribe_messages():
                await ws.send(json.dumps(msg))

            async for raw in ws:
                if self._stop_event.is_set():
                    break
                if isinstance(raw, bytes):
                    raw = raw.decode("utf-8")

                if raw.startswith("{"):
                    data = json.loads(raw)
                    header = data.get("header", {})
                    if header.get("tr_id") == "PINGPONG":
                        try:
                            await ws.send(raw)
                        except Exception:
                            pass
                        continue
                    self.handle_json_message(data)
                    continue

                self.handle_raw_message(raw)

    def stop(self) -> None:
        self._stop_event.set()

    def _build_header(self, tr_type: str = "1") -> dict:
        return {
            "approval_key": self._approval_key,
            "custtype": "P",
            "tr_type": tr_type,
            "content-type": "utf-8",
        }

    @abstractmethod
    def get_subscribe_messages(self) -> list[dict]:
        pass

    @abstractmethod
    def handle_raw_message(self, raw: str) -> None:
        pass

    def handle_json_message(self, data: dict) -> None:
        self._logger.debug("[%s] JSON: %s", self._name, data)


# ---------------------------------------------------------------------------
# UnifiedCollector
# ---------------------------------------------------------------------------

class UnifiedCollector(KISWebSocketClient):
    """
    KIS Tick(H0STCNT0) 및 Depth(H0STASP0)를 하나의 WebSocket 연결에서 수집.
    다수 종목 동시 구독.
    """

    # H0STCNT0 필드 인덱스
    _T_FIELD_SYMBOL = 0
    _T_FIELD_PRICE = 2
    _T_FIELD_VOLUME = 13
    _T_FIELD_SIDE = 15
    _T_EXPECTED_COUNT = 46

    # H0STASP0 필드 인덱스
    _D_FIELD_SYMBOL = 0
    _D_ASK_PRICE_START = 3
    _D_BID_PRICE_START = 13
    _D_ASK_VOL_START = 23
    _D_BID_VOL_START = 33
    _D_FIELD_TOTAL_ASK_VOL = 43
    _D_FIELD_TOTAL_BID_VOL = 45
    _D_EXPECTED_COUNT = 50

    def __init__(
        self,
        tick_queue: asyncio.Queue,
        depth_queue: asyncio.Queue,
        symbols: list[str],
        config: dict,
        depth_throttle_ms: int = 200,
    ) -> None:
        super().__init__("UnifiedCollector", config)
        self._tick_queue = tick_queue
        self._depth_queue = depth_queue
        self._symbols = symbols
        self._depth_throttle_ms = depth_throttle_ms
        self._last_depth_ns: dict[str, int] = {}
        self._last_recv_ns = time.time_ns()
        self._latency_flag = False

    def get_subscribe_messages(self) -> list[dict]:
        msgs = []
        for sym in self._symbols:
            msgs.append({
                "header": self._build_header(),
                "body": {"input": {"tr_id": TR_ID_TICK_DATA, "tr_key": sym}},
            })
            msgs.append({
                "header": self._build_header(),
                "body": {"input": {"tr_id": TR_ID_DEPTH_DATA, "tr_key": sym}},
            })
        return msgs

    def handle_raw_message(self, raw: str) -> None:
        parts = raw.split("|")
        if len(parts) < 4:
            return
        tr_id = parts[1].strip()

        now_ns = time.time_ns()
        if (now_ns - self._last_recv_ns) > 5_000_000_000:
            self._latency_flag = True
        else:
            self._latency_flag = False
        self._last_recv_ns = now_ns

        if tr_id == TR_ID_TICK_DATA:
            self._handle_tick(parts[3])
        elif tr_id == TR_ID_DEPTH_DATA:
            self._handle_depth(parts[3])

    def _handle_tick(self, body_str: str) -> None:
        fields = body_str.split("^")
        if len(fields) < self._T_EXPECTED_COUNT:
            return
        try:
            raw_side = fields[self._T_FIELD_SIDE]
            side = 1 if raw_side == "1" else 2
            parsed = {
                "symbol": fields[self._T_FIELD_SYMBOL].strip(),
                "price": float(fields[self._T_FIELD_PRICE]),
                "volume": int(fields[self._T_FIELD_VOLUME]),
                "side": side,
                "recv_ns": time.time_ns(),
                "latency_flag": self._latency_flag,
            }
            self._tick_queue.put_nowait(parsed)
        except (ValueError, IndexError):
            pass
        except asyncio.QueueFull:
            self._logger.warning("Tick Queue full — drop")

    def _handle_depth(self, body_str: str) -> None:
        fields = body_str.split("^")
        if len(fields) < self._D_EXPECTED_COUNT:
            return

        symbol = fields[self._D_FIELD_SYMBOL].strip()
        now_ns = time.monotonic_ns()
        last_ns = self._last_depth_ns.get(symbol, 0)
        if (now_ns - last_ns) / 1_000_000 < self._depth_throttle_ms:
            return

        try:
            asks, bids, ask_vols, bid_vols = [], [], [], []
            for i in range(10):
                asks.append(float(fields[self._D_ASK_PRICE_START + i]))
                bids.append(float(fields[self._D_BID_PRICE_START + i]))
                ask_vols.append(int(fields[self._D_ASK_VOL_START + i]))
                bid_vols.append(int(fields[self._D_BID_VOL_START + i]))

            parsed = {
                "symbol": symbol,
                "best_ask": asks[0],
                "best_bid": bids[0],
                "best_ask_vol": ask_vols[0],
                "best_bid_vol": bid_vols[0],
                "asks": asks,
                "bids": bids,
                "ask_vols": ask_vols,
                "bid_vols": bid_vols,
                "ask_vol_l5": sum(ask_vols[:5]),
                "bid_vol_l5": sum(bid_vols[:5]),
                "total_ask_vol": int(fields[self._D_FIELD_TOTAL_ASK_VOL]),
                "total_bid_vol": int(fields[self._D_FIELD_TOTAL_BID_VOL]),
                "recv_ns": time.time_ns(),
                "latency_flag": self._latency_flag,
            }
            self._depth_queue.put_nowait(parsed)
            self._last_depth_ns[symbol] = now_ns
        except (ValueError, IndexError):
            pass
        except asyncio.QueueFull:
            pass


# ---------------------------------------------------------------------------
# BinAggregator (종목별 1초 Bin 집계)
# ---------------------------------------------------------------------------

class BinAggregator:
    """
    tick_queue에서 특정 종목의 틱을 소비하여 1초 BinSnapshot으로 집계.
    snapshot_queue에 BinSnapshot을 삽입.
    """

    def __init__(
        self,
        source_queue: asyncio.Queue,
        snapshot_queue: asyncio.Queue,
        depth_queue: asyncio.Queue,
        symbol: str,
        tick_size: float = 1.0,
        log_level: str = "INFO",
        stop_event: Optional[asyncio.Event] = None,
    ) -> None:
        self._source_queue = source_queue
        self._snapshot_queue = snapshot_queue
        self._depth_queue = depth_queue
        self._symbol = symbol
        self._tick_size = tick_size
        self._logger = get_logger(f"BinAggregator.{symbol}", log_level)
        self._stop_event = stop_event or asyncio.Event()

        # 호가 상태
        self._best_ask: Optional[float] = None
        self._best_bid: Optional[float] = None
        self._best_ask_vol: int = 0
        self._best_bid_vol: int = 0
        self._ask_vol_l5: int = 0
        self._bid_vol_l5: int = 0
        self._total_ask_vol: int = 0
        self._total_bid_vol: int = 0
        self._prev_total_depth: int = 0

        # Bin 버퍼
        self._buf_prices: list[float] = []
        self._buf_volumes: list[int] = []
        self._buf_buy_volumes: list[int] = []
        self._buf_sell_volumes: list[int] = []
        self._trade_count: int = 0

        # Lee-Ready 상태
        self._prev_mid: Optional[float] = None
        self._prev_close: Optional[float] = None
        self._prev_direction: int = 1
        self._mid_flag: bool = False

        self._bin_start_ns: int = 0

    async def run(self) -> None:
        """메인 루프. 1초 경계를 단조 시계 기준으로 계산."""
        BIN_NS = 1_000_000_000
        now_ns = time.monotonic_ns()
        self._bin_start_ns = now_ns - (now_ns % BIN_NS)

        while not self._stop_event.is_set():
            deadline_ns = self._bin_start_ns + BIN_NS
            remaining_s = (deadline_ns - time.monotonic_ns()) / 1e9

            if remaining_s > 0:
                try:
                    item = await asyncio.wait_for(
                        self._source_queue.get(), timeout=max(0.001, remaining_s)
                    )
                    self._consume_tick(item)
                    continue
                except asyncio.TimeoutError:
                    pass
                except asyncio.CancelledError:
                    break

            # Depth 업데이트
            self._drain_depth()

            # Bin 마감
            snap = self._close_bin()
            try:
                self._snapshot_queue.put_nowait(snap)
            except asyncio.QueueFull:
                self._logger.warning("snapshot_queue 가득 참 — BinSnapshot 드롭")

            self._bin_start_ns += BIN_NS

    def _consume_tick(self, tick: dict) -> None:
        price = tick["price"]
        volume = tick["volume"]
        side = tick["side"]

        if not self._buf_prices:
            # Bin open
            pass
        self._buf_prices.append(price)
        self._buf_volumes.append(volume)
        if side == 1:
            self._buf_buy_volumes.append(volume)
        else:
            self._buf_sell_volumes.append(volume)
        self._trade_count += 1

    def _drain_depth(self) -> None:
        """depth_queue에서 이 종목의 최신 호가 가져오기."""
        while True:
            try:
                d = self._depth_queue.get_nowait()
            except asyncio.QueueEmpty:
                break
            if d.get("symbol") != self._symbol:
                # 다른 종목이면 되돌리기 불가 — 드롭 (라우팅 완료 후에는 발생 안 함)
                continue
            total_depth = self._total_ask_vol + self._total_bid_vol
            self._prev_total_depth = total_depth
            self._best_ask = d["best_ask"]
            self._best_bid = d["best_bid"]
            self._best_ask_vol = d["best_ask_vol"]
            self._best_bid_vol = d["best_bid_vol"]
            self._ask_vol_l5 = d["ask_vol_l5"]
            self._bid_vol_l5 = d["bid_vol_l5"]
            self._total_ask_vol = d["total_ask_vol"]
            self._total_bid_vol = d["total_bid_vol"]

    def _close_bin(self) -> BinSnapshot:
        ts = self._bin_start_ns  # epoch 기준이 아닌 monotonic이지만 consistent

        if not self._buf_prices:
            close = self._prev_close or 0.0
            spread = 0.0
            if self._best_ask and self._best_bid:
                spread = self._best_ask - self._best_bid
            snap = BinSnapshot(
                ts=ts, symbol=self._symbol,
                open_price=close, high_price=close,
                low_price=close, close_price=close,
                total_volume=0, buy_volume=0, sell_volume=0,
                net_delta=0, volume_imbalance=0.0,
                trade_count=0, trade_intensity=0.0,
                spread=spread, mid_flag=False, empty_bin=True,
                depth_imbalance_l1=self._depth_imbalance_l1(),
                depth_imbalance_l5=self._depth_imbalance_l5(),
                depth_imbalance_total=self._depth_imbalance_total(),
                depth_vol_delta=self._depth_vol_delta(),
            )
            return snap

        open_p = self._buf_prices[0]
        high_p = max(self._buf_prices)
        low_p = min(self._buf_prices)
        close_p = self._buf_prices[-1]
        total_vol = sum(self._buf_volumes)
        buy_vol = sum(self._buf_buy_volumes)
        sell_vol = sum(self._buf_sell_volumes)
        net_delta = buy_vol - sell_vol
        vol_imb = net_delta / total_vol if total_vol > 0 else 0.0

        spread = 0.0
        mid_flag = False
        if self._best_ask and self._best_bid and self._best_ask > 0:
            spread = self._best_ask - self._best_bid
            mid_flag = spread > 0

        snap = BinSnapshot(
            ts=ts, symbol=self._symbol,
            open_price=open_p, high_price=high_p,
            low_price=low_p, close_price=close_p,
            total_volume=total_vol, buy_volume=buy_vol, sell_volume=sell_vol,
            net_delta=net_delta, volume_imbalance=vol_imb,
            trade_count=self._trade_count, trade_intensity=float(self._trade_count),
            spread=spread, mid_flag=mid_flag, empty_bin=False,
            depth_imbalance_l1=self._depth_imbalance_l1(),
            depth_imbalance_l5=self._depth_imbalance_l5(),
            depth_imbalance_total=self._depth_imbalance_total(),
            depth_vol_delta=self._depth_vol_delta(),
        )

        self._prev_close = close_p
        self._buf_prices.clear()
        self._buf_volumes.clear()
        self._buf_buy_volumes.clear()
        self._buf_sell_volumes.clear()
        self._trade_count = 0
        return snap

    def _depth_imbalance_l1(self) -> float:
        total = self._best_ask_vol + self._best_bid_vol
        if total == 0:
            return 0.0
        return (self._best_bid_vol - self._best_ask_vol) / total

    def _depth_imbalance_l5(self) -> float:
        total = self._ask_vol_l5 + self._bid_vol_l5
        if total == 0:
            return 0.0
        return (self._bid_vol_l5 - self._ask_vol_l5) / total

    def _depth_imbalance_total(self) -> float:
        total = self._total_ask_vol + self._total_bid_vol
        if total == 0:
            return 0.0
        return (self._total_bid_vol - self._total_ask_vol) / total

    def _depth_vol_delta(self) -> float:
        curr = self._total_ask_vol + self._total_bid_vol
        if self._prev_total_depth == 0:
            return 0.0
        return (curr - self._prev_total_depth) / self._prev_total_depth


# ---------------------------------------------------------------------------
# SnapshotStore (SQLite)
# ---------------------------------------------------------------------------

class SnapshotStore:
    """BinSnapshot / 원천 Tick / 호가 스냅샷을 SQLite에 저장."""

    def __init__(self, db_path: str, snapshot_queue: Optional[asyncio.Queue] = None):
        self._db_path = db_path
        self._snapshot_queue = snapshot_queue
        self._logger = get_logger("SnapshotStore")
        self._init_db()

    def _init_db(self) -> None:
        os.makedirs(os.path.dirname(os.path.abspath(self._db_path)), exist_ok=True)
        conn = sqlite3.connect(self._db_path)
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("""
            CREATE TABLE IF NOT EXISTS bin_snapshots (
                ts INTEGER,
                symbol TEXT,
                open_price REAL,
                high_price REAL,
                low_price REAL,
                close_price REAL,
                total_volume INTEGER,
                buy_volume INTEGER,
                sell_volume INTEGER,
                net_delta INTEGER,
                volume_imbalance REAL,
                trade_count INTEGER,
                trade_intensity REAL,
                spread REAL,
                mid_flag INTEGER,
                empty_bin INTEGER,
                latency_flag INTEGER,
                close_latency_us INTEGER,
                depth_imbalance_l1 REAL,
                depth_imbalance_l5 REAL,
                depth_imbalance_total REAL,
                depth_vol_delta REAL,
                PRIMARY KEY (symbol, ts)
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS raw_ticks (
                ts_ns INTEGER,
                symbol TEXT,
                price REAL,
                qty INTEGER,
                side INTEGER,
                PRIMARY KEY (symbol, ts_ns)
            )
        """)
        # 호가 스냅샷 테이블
        depth_cols = ["ts_ns INTEGER", "symbol TEXT"]
        for i in range(1, 11):
            depth_cols += [
                f"bid_p{i} REAL", f"bid_v{i} INTEGER",
                f"ask_p{i} REAL", f"ask_v{i} INTEGER",
            ]
        depth_cols += ["total_bid_v INTEGER", "total_ask_v INTEGER",
                       "PRIMARY KEY (symbol, ts_ns)"]
        conn.execute(
            f"CREATE TABLE IF NOT EXISTS orderbook_snapshots ({', '.join(depth_cols)})"
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_bin_symbol_ts ON bin_snapshots (symbol, ts)"
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_ticks_symbol_ts ON raw_ticks (symbol, ts_ns)"
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_depth_symbol_ts ON orderbook_snapshots (symbol, ts_ns)"
        )
        conn.commit()
        conn.close()

    def save(self, snap: BinSnapshot) -> None:
        conn = sqlite3.connect(self._db_path)
        conn.execute(
            "INSERT OR REPLACE INTO bin_snapshots VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                snap.ts, snap.symbol,
                snap.open_price, snap.high_price, snap.low_price, snap.close_price,
                snap.total_volume, snap.buy_volume, snap.sell_volume, snap.net_delta,
                snap.volume_imbalance, snap.trade_count, snap.trade_intensity,
                snap.spread, int(snap.mid_flag), int(snap.empty_bin),
                int(snap.latency_flag), snap.close_latency_us,
                snap.depth_imbalance_l1, snap.depth_imbalance_l5,
                snap.depth_imbalance_total, snap.depth_vol_delta,
            ),
        )
        conn.commit()
        conn.close()

    def save_raw_tick(self, tick: dict) -> None:
        conn = sqlite3.connect(self._db_path)
        conn.execute(
            "INSERT OR REPLACE INTO raw_ticks (ts_ns, symbol, price, qty, side) VALUES (?,?,?,?,?)",
            (tick["recv_ns"], tick["symbol"], tick["price"], tick["volume"], tick["side"]),
        )
        conn.commit()
        conn.close()

    def save_orderbook(self, depth: dict) -> None:
        conn = sqlite3.connect(self._db_path)
        c_list = ["ts_ns", "symbol"]
        vals: list = [depth["recv_ns"], depth["symbol"]]
        for i in range(10):
            c_list += [f"bid_p{i+1}", f"bid_v{i+1}", f"ask_p{i+1}", f"ask_v{i+1}"]
            vals += [
                depth["bids"][i], depth["bid_vols"][i],
                depth["asks"][i], depth["ask_vols"][i],
            ]
        c_list += ["total_bid_v", "total_ask_v"]
        vals += [depth["total_bid_vol"], depth["total_ask_vol"]]
        ph = ",".join(["?"] * len(vals))
        conn.execute(
            f"INSERT OR REPLACE INTO orderbook_snapshots ({','.join(c_list)}) VALUES ({ph})",
            vals,
        )
        conn.commit()
        conn.close()

    async def run(self) -> None:
        """큐에서 데이터를 소비하여 비동기로 SQLite에 저장."""
        if self._snapshot_queue is None:
            return
        while True:
            try:
                data = await self._snapshot_queue.get()
                if data == STOP_SENTINEL:
                    break
                if isinstance(data, BinSnapshot):
                    await asyncio.to_thread(self.save, data)
                elif isinstance(data, dict):
                    if "price" in data:
                        await asyncio.to_thread(self.save_raw_tick, data)
                    elif "asks" in data:
                        await asyncio.to_thread(self.save_orderbook, data)
                self._snapshot_queue.task_done()
            except Exception as e:
                self._logger.error("DB 저장 오류: %s", e)
                await asyncio.sleep(1)

    async def checkpoint(self) -> None:
        def _exec():
            conn = sqlite3.connect(self._db_path)
            conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            conn.close()
        await asyncio.to_thread(_exec)
