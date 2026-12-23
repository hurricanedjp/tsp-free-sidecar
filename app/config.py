"""Sidecar 运行时环境变量与默认配置。"""
from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Settings:
    port: int = int(os.getenv("SIDECAR_PORT", "3021"))
    cache_dir: Path = Path(os.getenv("SIDECAR_CACHE_DIR", "/cache"))
    tsp_data_dir: Path = Path(os.getenv("TSP_DATA_DIR", "/tsp_data"))
    full_minute_retention_days: int = int(os.getenv("FULL_MINUTE_RETENTION_DAYS", "7"))
    aggregator_interval_sec: int = int(os.getenv("AGGREGATOR_INTERVAL_SEC", "10"))
    qmt_bridge_url: str = os.getenv("QMT_BRIDGE_URL", "").strip().rstrip("/")
    enable_baostock: bool = os.getenv("ENABLE_BAOSTOCK", "true").lower() in ("1", "true", "yes")
    httpx_log_level: str = os.getenv("HTTPX_LOG_LEVEL", "WARNING").strip().upper()


settings = Settings()
