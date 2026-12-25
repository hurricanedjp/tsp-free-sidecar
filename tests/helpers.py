"""离线回归测试公共夹具与样本构造方法。"""
from __future__ import annotations

import atexit
import os
import shutil
import tempfile
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import patch
from zoneinfo import ZoneInfo

if not os.environ.get("SIDECAR_TEST_ALLOW_REAL_DIRS"):
    _TEST_ROOT = tempfile.mkdtemp(prefix="sidecar-test-")
    os.environ["SIDECAR_CACHE_DIR"] = os.path.join(_TEST_ROOT, "cache")
    os.environ["TSP_DATA_DIR"] = os.path.join(_TEST_ROOT, "tsp_data")
    os.environ.pop("QMT_BRIDGE_URL", None)
    atexit.register(shutil.rmtree, _TEST_ROOT, True)

from app import router_service  # noqa: E402
from app.providers.http_sources import http_sources  # noqa: E402
from app.storage import ParquetStorage  # noqa: E402

BJ = ZoneInfo("Asia/Shanghai")


def make_sample_bars(day_s: str, symbols: list[str]) -> list[dict]:
    bars: list[dict] = []
    for sym in symbols:
        bars.append({
            "symbol": sym,
            "datetime": f"{day_s} 09:31:00",
            "open": 10.0,
            "high": 10.2,
            "low": 9.9,
            "close": 10.1,
            "volume": 100.0,
            "amount": 101000.0,
        })
        bars.append({
            "symbol": sym,
            "datetime": f"{day_s} 15:00:00",
            "open": 10.1,
            "high": 10.3,
            "low": 10.0,
            "close": 10.2,
            "volume": 200.0,
            "amount": 204000.0,
        })
    return bars


def make_qq_quote_payload(
    code: str,
    name: str,
    last: str,
    prev: str,
    open_p: str,
    vol: str,
    ts14: str,
    *,
    bids: tuple[tuple[str, str], ...] = (),
    asks: tuple[tuple[str, str], ...] = (),
    high: str | None = None,
    low: str | None = None,
    slash35: str | None = None,
) -> str:
    parts = [""] * 40
    parts[1], parts[2], parts[3], parts[4], parts[5], parts[6] = name, code, last, prev, open_p, vol
    for idx, (p, v) in enumerate(bids[:5]):
        parts[9 + idx * 2], parts[10 + idx * 2] = p, v
    for idx, (p, v) in enumerate(asks[:5]):
        parts[19 + idx * 2], parts[20 + idx * 2] = p, v
    parts[30] = ts14
    parts[33] = high if high is not None else last
    parts[34] = low if low is not None else prev
    parts[35] = slash35 if slash35 is not None else f"{last}/{vol}/100000"
    return "~".join(parts)


def make_daily_quotes(day_s: str, count: int, *, ts_ms: int = 1796972400000) -> list[dict]:
    return [
        {
            "symbol": f"{i:06d}.SZ",
            "trade_date": day_s,
            "open": 10.0,
            "high": 10.5,
            "low": 9.8,
            "last_price": 10.2,
            "volume": 1000.0,
            "amount": 1020000.0,
            "timestamp": ts_ms,
        }
        for i in range(1, count + 1)
    ]


@contextmanager
def temp_storage() -> Iterator[ParquetStorage]:
    with tempfile.TemporaryDirectory() as tmp:
        yield ParquetStorage(Path(tmp))


@contextmanager
def isolated_empty_cache() -> Iterator[None]:
    backup = dict(router_service._EMPTY_CACHE)
    try:
        router_service._EMPTY_CACHE.clear()
        yield
    finally:
        router_service._EMPTY_CACHE.clear()
        router_service._EMPTY_CACHE.update(backup)


@contextmanager
def isolated_calendar_state() -> Iterator[None]:
    saved = (
        list(http_sources._cal_days),
        http_sources._cal_ts,
        http_sources._cal_bj_date,
        http_sources._cal_bj_hhmm,
        http_sources._cal_stale,
        http_sources._cal_last_fail_ts,
    )
    try:
        yield
    finally:
        (
            http_sources._cal_days,
            http_sources._cal_ts,
            http_sources._cal_bj_date,
            http_sources._cal_bj_hhmm,
            http_sources._cal_stale,
            http_sources._cal_last_fail_ts,
        ) = saved


@contextmanager
def relaxed_finalize_thresholds(
    *,
    symbols: int = 2,
    rows: int = 4,
    bars_per_sym: int = 2,
    sh: int = 1,
    sz: int = 1,
    bj: int = 0,
) -> Iterator[None]:
    with (
        patch("app.aggregator._MIN_FINALIZE_SYMBOLS", symbols),
        patch("app.aggregator._MIN_FINALIZE_ROWS", rows),
        patch("app.aggregator._MIN_BARS_PER_FULL_SYMBOL", bars_per_sym),
        patch("app.aggregator._MIN_FINALIZE_SH", sh),
        patch("app.aggregator._MIN_FINALIZE_SZ", sz),
        patch("app.aggregator._MIN_FINALIZE_BJ", bj),
    ):
        yield
