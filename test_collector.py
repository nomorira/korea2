"""
test_collector.py — Korea2 수집기 단위 테스트
"""
from __future__ import annotations

import asyncio
import os
import datetime

import pytest

# collector.py 로드
from collector import (
    BinAggregator,
    BinSnapshot,
    MarketHoursGuard,
    SnapshotStore,
    STOP_SENTINEL,
)
from universe import get_symbols, KOSPI_TOP20

# ---------------------------------------------------------------------------
# MarketHoursGuard 테스트
# ---------------------------------------------------------------------------

class TestMarketHoursGuard:
    def setup_method(self):
        self.guard = MarketHoursGuard()

    def _mock_now(self, hour: int, minute: int, weekday: int = 1):
        """weekday: 0=월, 6=일"""
        _KST = datetime.timezone(datetime.timedelta(hours=9))
        return datetime.datetime(2026, 2, 23, hour, minute, 0, tzinfo=_KST)

    def test_market_open_hours(self, monkeypatch):
        """09:30 KST 평일 → 장 중"""
        _KST = datetime.timezone(datetime.timedelta(hours=9))
        monkeypatch.setattr(
            MarketHoursGuard, "_now_kst",
            staticmethod(lambda: datetime.datetime(2026, 2, 23, 9, 30, 0, tzinfo=_KST))
        )
        assert self.guard.is_market_open() is True

    def test_market_before_open(self, monkeypatch):
        """08:59 KST → 장 전"""
        _KST = datetime.timezone(datetime.timedelta(hours=9))
        monkeypatch.setattr(
            MarketHoursGuard, "_now_kst",
            staticmethod(lambda: datetime.datetime(2026, 2, 23, 8, 59, 0, tzinfo=_KST))
        )
        assert self.guard.is_market_open() is False

    def test_market_after_close(self, monkeypatch):
        """15:30 KST → 마감"""
        _KST = datetime.timezone(datetime.timedelta(hours=9))
        monkeypatch.setattr(
            MarketHoursGuard, "_now_kst",
            staticmethod(lambda: datetime.datetime(2026, 2, 23, 15, 30, 0, tzinfo=_KST))
        )
        assert self.guard.is_market_open() is False

    def test_market_weekend(self, monkeypatch):
        """토요일 → 장 외"""
        _KST = datetime.timezone(datetime.timedelta(hours=9))
        # 2026-02-21 = 토요일
        monkeypatch.setattr(
            MarketHoursGuard, "_now_kst",
            staticmethod(lambda: datetime.datetime(2026, 2, 21, 10, 0, 0, tzinfo=_KST))
        )
        assert self.guard.is_market_open() is False

    def test_seconds_to_close_positive(self, monkeypatch):
        """장 중이면 양수 반환"""
        _KST = datetime.timezone(datetime.timedelta(hours=9))
        monkeypatch.setattr(
            MarketHoursGuard, "_now_kst",
            staticmethod(lambda: datetime.datetime(2026, 2, 23, 9, 0, 0, tzinfo=_KST))
        )
        secs = self.guard.seconds_to_close()
        assert secs > 0
        assert abs(secs - 6.5 * 3600) < 5

    def test_seconds_to_close_zero_when_closed(self, monkeypatch):
        """장 외이면 0 반환"""
        _KST = datetime.timezone(datetime.timedelta(hours=9))
        monkeypatch.setattr(
            MarketHoursGuard, "_now_kst",
            staticmethod(lambda: datetime.datetime(2026, 2, 23, 16, 0, 0, tzinfo=_KST))
        )
        assert self.guard.seconds_to_close() == 0.0


# ---------------------------------------------------------------------------
# Universe 테스트
# ---------------------------------------------------------------------------

class TestUniverse:
    def test_default_top20(self):
        os.environ.pop("KIS_SYMBOLS", None)
        symbols = get_symbols()
        assert symbols == KOSPI_TOP20
        assert len(symbols) == 20

    def test_env_override(self, monkeypatch):
        monkeypatch.setenv("KIS_SYMBOLS", "005930,000660,035420")
        symbols = get_symbols()
        assert symbols == ["005930", "000660", "035420"]

    def test_env_override_empty_falls_back(self, monkeypatch):
        monkeypatch.setenv("KIS_SYMBOLS", "   ")
        symbols = get_symbols()
        assert symbols == KOSPI_TOP20


# ---------------------------------------------------------------------------
# BinAggregator 테스트
# ---------------------------------------------------------------------------

class TestBinAggregator:
    @pytest.mark.asyncio
    async def test_bin_snapshot_from_ticks(self):
        """틱 주입 → BinSnapshot 생성 검증."""
        src_q: asyncio.Queue = asyncio.Queue()
        snap_q: asyncio.Queue = asyncio.Queue()
        depth_q: asyncio.Queue = asyncio.Queue()
        stop = asyncio.Event()

        agg = BinAggregator(
            source_queue=src_q,
            snapshot_queue=snap_q,
            depth_queue=depth_q,
            symbol="005930",
            stop_event=stop,
        )

        # 틱 2개 주입
        await src_q.put({"symbol": "005930", "price": 60000.0, "volume": 10, "side": 1, "recv_ns": 1, "latency_flag": False})
        await src_q.put({"symbol": "005930", "price": 60100.0, "volume": 5, "side": 2, "recv_ns": 2, "latency_flag": False})

        # 짧게 실행 후 중단
        async def _stopper():
            await asyncio.sleep(1.5)
            stop.set()

        await asyncio.gather(agg.run(), _stopper())

        # 최소 1개 스냅샷 생성 확인
        assert not snap_q.empty()
        snap = snap_q.get_nowait()
        assert isinstance(snap, BinSnapshot)
        assert snap.symbol == "005930"
        assert snap.open_price == 60000.0
        assert snap.close_price == 60100.0
        assert snap.total_volume == 15
        assert snap.buy_volume == 10
        assert snap.sell_volume == 5

    @pytest.mark.asyncio
    async def test_empty_bin(self):
        """틱 없는 Bin → empty_bin=True."""
        src_q: asyncio.Queue = asyncio.Queue()
        snap_q: asyncio.Queue = asyncio.Queue()
        depth_q: asyncio.Queue = asyncio.Queue()
        stop = asyncio.Event()

        agg = BinAggregator(
            source_queue=src_q,
            snapshot_queue=snap_q,
            depth_queue=depth_q,
            symbol="000660",
            stop_event=stop,
        )

        async def _stopper():
            await asyncio.sleep(1.5)
            stop.set()

        await asyncio.gather(agg.run(), _stopper())

        snap = snap_q.get_nowait()
        assert snap.empty_bin is True


# ---------------------------------------------------------------------------
# SnapshotStore 테스트
# ---------------------------------------------------------------------------

class TestSnapshotStore:
    def _make_snap(self, symbol: str = "005930", ts: int = 1000) -> BinSnapshot:
        return BinSnapshot(
            ts=ts, symbol=symbol,
            open_price=60000.0, high_price=60200.0,
            low_price=59900.0, close_price=60100.0,
            total_volume=100, buy_volume=60, sell_volume=40,
            net_delta=20, volume_imbalance=0.2,
            trade_count=10, trade_intensity=10.0,
            spread=10.0, mid_flag=True,
        )

    def test_save_and_load(self, tmp_path):
        db = str(tmp_path / "test.db")
        store = SnapshotStore(db_path=db)
        snap = self._make_snap()
        store.save(snap)

        import sqlite3
        conn = sqlite3.connect(db)
        row = conn.execute(
            "SELECT symbol, close_price FROM bin_snapshots WHERE symbol=?",
            ("005930",)
        ).fetchone()
        conn.close()
        assert row is not None
        assert row[0] == "005930"
        assert row[1] == 60100.0

    def test_save_multiple_symbols(self, tmp_path):
        db = str(tmp_path / "test.db")
        store = SnapshotStore(db_path=db)
        for sym in ["005930", "000660", "035420"]:
            store.save(self._make_snap(symbol=sym, ts=1000))

        import sqlite3
        conn = sqlite3.connect(db)
        count = conn.execute("SELECT COUNT(*) FROM bin_snapshots").fetchone()[0]
        conn.close()
        assert count == 3

    @pytest.mark.asyncio
    async def test_async_run_saves_snapshot(self, tmp_path):
        db = str(tmp_path / "test.db")
        q: asyncio.Queue = asyncio.Queue()
        store = SnapshotStore(db_path=db, snapshot_queue=q)

        snap = self._make_snap()
        await q.put(snap)
        await q.put(STOP_SENTINEL)

        await store.run()

        import sqlite3
        conn = sqlite3.connect(db)
        count = conn.execute("SELECT COUNT(*) FROM bin_snapshots").fetchone()[0]
        conn.close()
        assert count == 1
