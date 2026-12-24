"""FastAPI Sidecar 服务入口。"""
from __future__ import annotations

import logging
from contextlib import asynccontextmanager
from typing import Any

from fastapi import Body, FastAPI, HTTPException

from app.aggregator import aggregator, partition_health_summary
from app.config import settings
from app.providers.qmt_bridge import qmt_bridge
from app.router_service import (
    handle_daily,
    handle_depth5,
    handle_full_minute,
    handle_minute,
    handle_realtime,
)
from app.storage import storage
from app.symbols import registry

_MAX_SYMBOLS_PER_REQUEST = 10_000


def _validate_symbols_limit(payload: dict[str, Any]) -> None:
    symbols = payload.get("symbols")
    if symbols is None:
        return
    if isinstance(symbols, str):
        count = sum(1 for s in symbols.split(",") if s.strip())
    elif isinstance(symbols, list):
        count = len(symbols)
    else:
        raise HTTPException(status_code=400, detail="symbols 必须为列表或逗号分隔字符串")
    if count > _MAX_SYMBOLS_PER_REQUEST:
        raise HTTPException(status_code=400, detail=f"symbols 数量超过上限 ({count} > {_MAX_SYMBOLS_PER_REQUEST})")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
_httpx_level = getattr(logging, settings.httpx_log_level, logging.WARNING)
logging.getLogger("httpx").setLevel(_httpx_level)
logging.getLogger("httpcore").setLevel(_httpx_level)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    aggregator.start()
    try:
        yield
    finally:
        await aggregator.stop()
        await qmt_bridge.close()


app = FastAPI(
    title="TSP Free Minute Data Sidecar",
    version="1.2.0",
    lifespan=lifespan,
)


@app.get("/health")
async def health() -> dict[str, Any]:
    registry.refresh_if_needed()
    return {
        "status": "ok",
        "sources": ["tencent_daily", "tencent_5d_1m", "sina_kline", "eastmoney_fallback"],
        "qmt_bridge_enabled": qmt_bridge.enabled,
        "aggregator": aggregator.memory_stats(),
        "storage": storage.stats(),
        "partition_health": partition_health_summary(),
        "instruments": {
            "stocks": len(registry._stocks),
            "etfs": len(registry._etfs),
            "indices": len(registry._indices),
        },
        "full_minute_retention_days": settings.full_minute_retention_days,
    }


@app.post("/tsp/minute")
async def tsp_minute(payload: dict[str, Any] = Body(default_factory=dict)) -> dict[str, list[dict]]:
    _validate_symbols_limit(payload)
    rows = await handle_minute(payload)
    return {"data": rows}


@app.post("/tsp/full_minute")
async def tsp_full_minute(payload: dict[str, Any] = Body(default_factory=dict)) -> dict[str, list[dict]]:
    _validate_symbols_limit(payload)
    rows = await handle_full_minute(payload)
    return {"data": rows}


@app.post("/tsp/realtime")
async def tsp_realtime(payload: dict[str, Any] = Body(default_factory=dict)) -> dict[str, list[dict]]:
    _validate_symbols_limit(payload)
    rows = await handle_realtime(payload)
    return {"data": rows}


@app.post("/tsp/depth5")
async def tsp_depth5(payload: dict[str, Any] = Body(default_factory=dict)) -> dict[str, list[dict]]:
    _validate_symbols_limit(payload)
    rows = await handle_depth5(payload)
    return {"data": rows}


@app.post("/tsp/daily")
async def tsp_daily(payload: dict[str, Any] = Body(default_factory=dict)) -> dict[str, list[dict]]:
    _validate_symbols_limit(payload)
    rows = await handle_daily(payload)
    return {"data": rows}


@app.post("/admin/reconcile-today")
async def admin_reconcile_today(days: int = 1, force: bool = False) -> dict[str, Any]:
    return await aggregator.reconcile_with_tencent(days=days, auto_prune=True, force=force)
