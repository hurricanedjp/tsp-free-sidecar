"""东方财富历史股本变更数据解析与全量拉取模块（严格对齐 TSP financials/shares 契约）。"""
from __future__ import annotations

import asyncio
import logging
import re
from typing import Any

import httpx
import polars as pl

from app.symbols import normalize_symbol

logger = logging.getLogger(__name__)

_EM_EQUITY_URL = "https://datacenter-web.eastmoney.com/api/data/v1/get"
_EM_EQUITY_COLUMNS = "SECUCODE,END_DATE,NOTICE_DATE,TOTAL_SHARES,UNLIMITED_SHARES,LISTED_A_SHARES"
_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
    ),
    "Referer": "https://emweb.securities.eastmoney.com/",
}
_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")

_SHARES_SCHEMA = {
    "symbol": pl.String,
    "period_end": pl.String,
    "announce_date": pl.String,
    "total_shares": pl.Float64,
    "float_shares": pl.Float64,
}


def _safe_float(val: object) -> float | None:
    if val is None or val == "":
        return None
    try:
        out = float(val)
        return out if out == out else None
    except (TypeError, ValueError):
        return None


def _clean_date(val: object) -> str | None:
    text = str(val or "").strip()[:10]
    return text if _DATE_RE.match(text) else None


def parse_eastmoney_equity_rows(
    raw_rows: list[dict[str, Any]],
    valid_symbols: set[str] | None = None,
) -> list[dict[str, Any]]:
    """将东方财富 RPT_F10_EH_EQUITY 原始行规范化为 TSP financials/shares 记录。

    - A+H 股优先取 LISTED_A_SHARES，避免将 H 股混入 A 股流通股本；
    - announce_date 取 max(NOTICE_DATE, END_DATE)，既防财报前泄，也防未来解禁提前生效。
    """
    records: list[dict[str, Any]] = []
    for row in raw_rows:
        raw_code = row.get("SECUCODE")
        if not raw_code:
            continue
        sym = normalize_symbol(str(raw_code))
        if not sym.endswith((".SH", ".SZ", ".BJ")):
            continue
        if valid_symbols is not None and sym not in valid_symbols:
            continue

        period_end = _clean_date(row.get("END_DATE"))
        if not period_end:
            continue

        notice_date = _clean_date(row.get("NOTICE_DATE"))
        announce_date = max(notice_date, period_end) if notice_date else period_end

        total_shares = _safe_float(row.get("TOTAL_SHARES"))
        listed_a = _safe_float(row.get("LISTED_A_SHARES"))
        unlimited = _safe_float(row.get("UNLIMITED_SHARES"))
        float_shares = listed_a if (listed_a is not None and listed_a > 0) else unlimited

        if total_shares is None or total_shares <= 0 or float_shares is None or float_shares <= 0:
            continue

        records.append({
            "symbol": sym,
            "period_end": period_end,
            "announce_date": announce_date,
            "total_shares": total_shares,
            "float_shares": float_shares,
        })
    return records


def build_shares_dataframe(records: list[dict[str, Any]]) -> pl.DataFrame:
    """构建严格匹配 TSP Schema 的去重排序 DataFrame。"""
    if not records:
        return pl.DataFrame(schema=_SHARES_SCHEMA)
    df = pl.DataFrame(records, schema=_SHARES_SCHEMA)
    return (
        df.unique(subset=["symbol", "period_end", "announce_date"], keep="last")
        .sort(["symbol", "period_end", "announce_date"])
    )


async def fetch_eastmoney_all_shares(
    valid_symbols: set[str] | None = None,
    *,
    page_size: int = 5000,
    concurrency: int = 6,
    max_fail_ratio: float = 0.02,
) -> pl.DataFrame:
    """并发分页拉取东方财富全市场历史股本变更记录。"""
    async def _fetch_page(client: httpx.AsyncClient, page: int) -> tuple[list[dict[str, Any]], int, bool]:
        params = {
            "reportName": "RPT_F10_EH_EQUITY",
            "columns": _EM_EQUITY_COLUMNS,
            "pageSize": str(page_size),
            "pageNumber": str(page),
        }
        for attempt in range(3):
            try:
                resp = await client.get(_EM_EQUITY_URL, params=params)
                resp.raise_for_status()
                payload = resp.json()
                if not payload.get("success"):
                    raise ValueError(f"success=False message={payload.get('message')}")
                res = payload.get("result") or {}
                rows = res.get("data") or []
                total_pages = int(res.get("pages") or 0)
                return rows, total_pages, True
            except Exception as exc:  # noqa: BLE001
                if attempt < 2:
                    await asyncio.sleep(0.5 * (attempt + 1))
                else:
                    logger.warning("东财历史股本第 %d 页重试后仍失败: %s", page, exc)
                    return [], 0, False
        return [], 0, False

    async with httpx.AsyncClient(
        trust_env=False,
        headers=_HEADERS,
        timeout=httpx.Timeout(20.0, connect=5.0),
        limits=httpx.Limits(max_connections=max(8, concurrency + 2), max_keepalive_connections=concurrency),
    ) as client:
        first_rows, total_pages, ok = await _fetch_page(client, 1)
        if not ok or total_pages <= 0:
            raise RuntimeError("东财历史股本首页拉取失败，中止同步")

        all_raw: list[dict[str, Any]] = list(first_rows)
        failed_pages: list[int] = []

        if total_pages > 1:
            sem = asyncio.Semaphore(concurrency)

            async def _worker(p: int) -> tuple[int, list[dict[str, Any]], bool]:
                async with sem:
                    rows, _, page_ok = await _fetch_page(client, p)
                    return p, rows, page_ok

            results = await asyncio.gather(*(_worker(p) for p in range(2, total_pages + 1)))
            for p, rows, page_ok in results:
                if not page_ok:
                    failed_pages.append(p)
                else:
                    all_raw.extend(rows)

    fail_ratio = len(failed_pages) / max(1, total_pages)
    if failed_pages:
        logger.warning(
            "东财历史股本存在失败页: failed=%d/%d (%.2f%%), pages=%s",
            len(failed_pages), total_pages, fail_ratio * 100.0, failed_pages[:20],
        )
    if fail_ratio > max_fail_ratio:
        raise RuntimeError(
            f"东财历史股本失败率过高 ({len(failed_pages)}/{total_pages} = {fail_ratio:.2%})，拒绝写入残缺表"
        )

    records = parse_eastmoney_equity_rows(all_raw, valid_symbols=valid_symbols)
    df = build_shares_dataframe(records)
    logger.info(
        "东财历史股本拉取完成: pages=%d, raw=%d, parsed=%d, final=%d, symbols=%d",
        total_pages, len(all_raw), len(records), df.height,
        df["symbol"].n_unique() if not df.is_empty() else 0,
    )
    return df
