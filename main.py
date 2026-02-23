"""
main.py — Korea2 데이터 수집기 진입점

장 영업 시간(09:00~15:30 KST, 평일)에만 수집 파이프라인을 실행한다.
장 종료 또는 SIGINT/SIGTERM 수신 시 정상 종료.

파이프라인:
  UnifiedCollector (WebSocket: Tick + Depth)
    → SymbolRouter (종목별 큐 라우팅)
      → BinAggregator × N  (1초 Bin 집계)
        → SnapshotStore (SQLite)
"""
from __future__ import annotations

import asyncio
import logging
import os
import signal
import sys
import time
from pathlib import Path

from collector import (
    BinAggregator,
    MarketHoursGuard,
    SnapshotStore,
    UnifiedCollector,
    get_logger,
    load_settings,
    STOP_SENTINEL,
)
from universe import get_symbols

_LOGGER: logging.Logger = get_logger("main")

# WAL 체크포인트 주기 (초)
_WAL_CHECKPOINT_INTERVAL = 3600  # 1시간

# 장 마감 전 종료 여유 (초)
_MARKET_CLOSE_MARGIN = 10


async def _symbol_router(
    shared_tick_q: asyncio.Queue,
    shared_depth_q: asyncio.Queue,
    tick_qs: dict[str, asyncio.Queue],
    depth_qs: dict[str, asyncio.Queue],
    stop_event: asyncio.Event,
) -> None:
    """공용 컬렉터 큐 → 종목별 큐 라우팅."""
    while not stop_event.is_set():
        drained = False
        while not shared_tick_q.empty():
            tick = shared_tick_q.get_nowait()
            sym = tick.get("symbol")
            if sym in tick_qs:
                try:
                    tick_qs[sym].put_nowait(tick)
                except asyncio.QueueFull:
                    pass
            drained = True

        while not shared_depth_q.empty():
            depth = shared_depth_q.get_nowait()
            sym = depth.get("symbol")
            if sym in depth_qs:
                try:
                    depth_qs[sym].put_nowait(depth)
                except asyncio.QueueFull:
                    pass
            drained = True

        await asyncio.sleep(0.0 if drained else 0.001)


async def _wal_checkpoint_loop(
    stop_event: asyncio.Event,
    store: SnapshotStore,
) -> None:
    """주기적 SQLite WAL 체크포인트."""
    while not stop_event.is_set():
        for _ in range(_WAL_CHECKPOINT_INTERVAL):
            if stop_event.is_set():
                return
            await asyncio.sleep(1)
        try:
            _LOGGER.info("WAL checkpoint 시작...")
            await store.checkpoint()
            _LOGGER.info("WAL checkpoint 완료")
        except Exception as e:
            _LOGGER.error("WAL checkpoint 오류: %s", e)


async def _market_close_watcher(
    stop_event: asyncio.Event,
    guard: MarketHoursGuard,
) -> None:
    """장 마감 시간이 되면 stop_event를 세팅하여 수집 종료."""
    while not stop_event.is_set():
        remaining = guard.seconds_to_close()
        if remaining <= _MARKET_CLOSE_MARGIN:
            _LOGGER.info("장 마감 도달 — 수집 파이프라인 종료")
            stop_event.set()
            return
        # 마감까지 남은 시간의 절반씩 대기 (최소 5초, 최대 60초)
        sleep_sec = max(5.0, min(60.0, remaining / 2))
        await asyncio.sleep(sleep_sec)


async def run_collection(settings: dict, symbols: list[str]) -> None:
    """단일 장 세션 데이터 수집 파이프라인 실행."""
    _LOGGER.info("수집 시작: %d 종목 → %s", len(symbols), symbols)

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()

    def _handle_signal():
        _LOGGER.info("종료 신호 수신")
        stop_event.set()

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, _handle_signal)
        except NotImplementedError:
            # Windows 호환
            signal.signal(sig, lambda *_: stop_event.set())

    # 큐 생성
    QS = 50_000
    shared_tick_q: asyncio.Queue = asyncio.Queue(maxsize=QS)
    shared_depth_q: asyncio.Queue = asyncio.Queue(maxsize=QS)
    store_q: asyncio.Queue = asyncio.Queue(maxsize=20_000)

    tick_qs = {sym: asyncio.Queue(maxsize=10_000) for sym in symbols}
    depth_qs = {sym: asyncio.Queue(maxsize=5_000) for sym in symbols}

    # 컴포넌트 초기화
    store = SnapshotStore(
        db_path=settings["db_path"],
        snapshot_queue=store_q,
    )
    collector = UnifiedCollector(
        tick_queue=shared_tick_q,
        depth_queue=shared_depth_q,
        symbols=symbols,
        config=settings,
        depth_throttle_ms=200,
    )
    guard = MarketHoursGuard(_LOGGER)

    aggregators = [
        BinAggregator(
            source_queue=tick_qs[sym],
            snapshot_queue=store_q,
            depth_queue=depth_qs[sym],
            symbol=sym,
            log_level=settings["log_level"],
            stop_event=stop_event,
        )
        for sym in symbols
    ]

    # 태스크 구성
    tasks: list[asyncio.Task] = [
        asyncio.create_task(collector.run(), name="UnifiedCollector"),
        asyncio.create_task(store.run(), name="SnapshotStore"),
        asyncio.create_task(
            _symbol_router(
                shared_tick_q, shared_depth_q,
                tick_qs, depth_qs, stop_event,
            ),
            name="SymbolRouter",
        ),
        asyncio.create_task(
            _wal_checkpoint_loop(stop_event, store),
            name="WalCheckpoint",
        ),
        asyncio.create_task(
            _market_close_watcher(stop_event, guard),
            name="MarketCloseWatcher",
        ),
        asyncio.create_task(stop_event.wait(), name="StopWatcher"),
    ]

    for i, agg in enumerate(aggregators):
        tasks.append(
            asyncio.create_task(agg.run(), name=f"BinAggregator.{symbols[i]}")
        )

    _LOGGER.info("모든 태스크 시작 (%d개)", len(tasks))

    done, pending = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)

    for t in done:
        if t.exception():
            _LOGGER.error("태스크 '%s' 예외: %s", t.get_name(), t.exception())
        else:
            _LOGGER.info("태스크 '%s' 정상 종료", t.get_name())

    stop_event.set()
    collector.stop()

    # 남은 태스크 취소
    for t in pending:
        t.cancel()
    await asyncio.gather(*pending, return_exceptions=True)

    # 마지막 WAL 체크포인트
    try:
        await store.checkpoint()
        _LOGGER.info("최종 WAL checkpoint 완료")
    except Exception as e:
        _LOGGER.warning("최종 WAL checkpoint 실패: %s", e)

    _LOGGER.info("수집 파이프라인 종료 완료")


async def main() -> None:
    """
    메인 진입점.

    DRY_RUN=true 이면 WebSocket 연결 없이 설정/장 시간 체크 후 종료.
    그 외에는 무한 루프:
      1. 장 시작까지 대기
      2. 수집 파이프라인 실행 (장 마감 시 자동 종료)
      3. 다음 날을 위해 대기 (또는 Cloud Run이면 컨테이너 종료)
    """
    try:
        settings = load_settings()
    except EnvironmentError as e:
        _LOGGER.critical("설정 오류: %s", e)
        sys.exit(1)

    symbols = get_symbols()
    guard = MarketHoursGuard(_LOGGER)

    _LOGGER.info("=== Korea2 Data Collector ===")
    _LOGGER.info("유니버스: %d 종목", len(symbols))
    _LOGGER.info("DB: %s", settings["db_path"])
    _LOGGER.info("DRY_RUN: %s", settings["dry_run"])

    if settings["dry_run"]:
        _LOGGER.info("DRY_RUN 모드 — 장 시간 체크 후 종료")
        _LOGGER.info("현재 장 중 여부: %s", guard.is_market_open())
        _LOGGER.info("장 시작까지: %.0f초", guard.seconds_to_open())
        return

    # PREVENT_LOOP=true 이면 Cloud Run 스타일 (한 세션만 실행 후 종료)
    prevent_loop = os.environ.get("PREVENT_LOOP", "false").lower() == "true"

    while True:
        # 장 영업 시간까지 대기
        await guard.wait_for_open()

        if guard.is_market_open():
            _LOGGER.info("장 시작 — 수집 파이프라인 가동")
            await run_collection(settings, symbols)
        else:
            _LOGGER.info("장 영업 시간이 아님 (로직 오류?)")

        if prevent_loop:
            _LOGGER.info("PREVENT_LOOP=true — 프로세스 종료 (Cloud Run 재기동 대기)")
            break

        # 내부 루프 방식: 다음 장 시작까지 대기
        remaining = guard.seconds_to_open()
        if remaining > 0:
            _LOGGER.info("다음 장 시작까지 %.0f분 대기...", remaining / 60)
            await guard.wait_for_open()


if __name__ == "__main__":
    asyncio.run(main())
