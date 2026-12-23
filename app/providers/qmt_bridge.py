"""未来 Windows 宿主机 miniQMT 桥接扩展适配器（环境变量 QMT_BRIDGE_URL 启用）。"""
from __future__ import annotations

import logging
from typing import Any

import httpx

from app.config import settings

logger = logging.getLogger(__name__)


class QmtBridgeClient:
    """当设置 QMT_BRIDGE_URL 时优先透传给宿主机 miniQMT 服务，失败自动回退免费源。"""

    def __init__(self) -> None:
        self._client = httpx.AsyncClient(
            trust_env=False,
            timeout=httpx.Timeout(10.0, connect=2.0),
        )

    @property
    def enabled(self) -> bool:
        return bool(settings.qmt_bridge_url)

    async def close(self) -> None:
        await self._client.aclose()

    async def forward(self, dataset: str, payload: dict[str, Any]) -> list[dict] | None:
        if not self.enabled:
            return None
        url = f"{settings.qmt_bridge_url}/tsp/{dataset}"
        try:
            resp = await self._client.post(url, json=payload)
            resp.raise_for_status()
            body = resp.json()
            rows = body.get("data") if isinstance(body, dict) else body
            if isinstance(rows, list) and rows:
                return rows
        except Exception as exc:  # noqa: BLE001
            logger.warning("miniQMT 桥接请求 %s 失败，自动回退免费源: %s", dataset, exc)
        return None


qmt_bridge = QmtBridgeClient()
