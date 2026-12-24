"""多源智能路由与 TSP 契约适配服务（含 O(1) 当日快速路径与退市股负缓存）。"""
from __future__ import annotations

import asyncio
import logging
import time
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from app.aggregator import aggregator, is_day_partition_healthy, is_intraday_session_active, is_trading_window
from app.providers.http_sources import http_sources
from app.providers.qmt_bridge import qmt_bridge
from app.storage import storage
from app.symbols import normalize_symbol, registry

logger = logging.getLogger(__name__)

_BJ_TZ = ZoneInfo("Asia/Shanghai")
_HTTP_SEMAPHORE = asyncio.Semaphore(20)
_DAILY_QUOTE_LOCK = asyncio.Lock()

# 退市/停牌等无数据标的负缓存: (norm_sym, freq, day_str) -> expire_ts
_EMPTY_CACHE: dict[tuple[str, str, str], float] = {}
_EMPTY_TTL_SEC = 900.0
_EMPTY_CACHE_MAX_SIZE = 10_000
_LAST_GAP_WARN_TS = 0.0
_MIN_DAILY_SNAPSHOT_VALID = 3000


def parse_dt_param(value: str | None) -> datetime | None:
    if not value:
        return None
    text = str(value).strip().replace("T", " ")
    if text.endswith("Z"):
        text = text[:-1]
    if "+" in text:
        text = text.split("+", 1)[0]
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%d"):
        try:
            return datetime.strptime(text[:19], fmt)
        except ValueError:
            continue
    return None


def _filter_range(
    bars: list[dict],
    start_s: str | None,
    end_s: str | None,
) -> list[dict]:
    if not bars:
        return []
    out: list[dict] = []
    for b in bars:
        dt_s = b["datetime"]
        if start_s and dt_s < start_s:
            continue
        if end_s and dt_s > end_s:
            continue
        out.append(b)
    return out


def _neg_day_key(day_str: str | None) -> str:
    return day_str or datetime.now(_BJ_TZ).strftime("%Y-%m-%d")


def _is_neg_cached(sym: str, freq: str, day_str: str | None = None) -> bool:
    key = (sym, freq, _neg_day_key(day_str))
    exp = _EMPTY_CACHE.get(key)
    if not exp:
        return False
    if time.time() > exp:
        _EMPTY_CACHE.pop(key, None)
        return False
    return True


def _mark_neg_cached(sym: str, freq: str, day_str: str | None = None) -> None:
    now_ts = time.time()
    if len(_EMPTY_CACHE) >= _EMPTY_CACHE_MAX_SIZE:
        expired = [k for k, exp in _EMPTY_CACHE.items() if exp <= now_ts]
        for k in expired:
            _EMPTY_CACHE.pop(k, None)
        if len(_EMPTY_CACHE) >= _EMPTY_CACHE_MAX_SIZE:
            oldest = sorted(_EMPTY_CACHE.items(), key=lambda kv: kv[1])[: len(_EMPTY_CACHE) // 2]
            for k, _ in oldest:
                _EMPTY_CACHE.pop(k, None)
    _EMPTY_CACHE[(sym, freq, _neg_day_key(day_str))] = now_ts + _EMPTY_TTL_SEC


async def _fetch_single_symbol_minute(
    symbol: str,
    start_time: datetime | None,
    end_time: datetime | None,
    asset_type_hint: str | None,
    freq: str,
    *,
    is_bulk: bool = False,
) -> list[dict]:
    norm_sym = normalize_symbol(symbol)
    asset_type = registry.infer_asset_type(norm_sym, asset_type_hint)
    now_bj = datetime.now(_BJ_TZ).replace(tzinfo=None)
    today_str = now_bj.strftime("%Y-%m-%d")

    eff_end = end_time or now_bj
    eff_start = start_time or (eff_end - timedelta(days=5))
    req_start_s = eff_start.strftime("%Y-%m-%d %H:%M:%S")
    req_end_s = eff_end.strftime("%Y-%m-%d %H:%M:%S")

    # 1. 当日 1m 快速路径（仅当内存从早盘起连续覆盖或已满日且确实命中该标的时秒返，防维表缺失/晚开机返回空）
    if freq == "1m" and req_start_s[:10] >= today_str:
        if aggregator.has_intraday_coverage(today_str, now_bj) or aggregator.has_memory_coverage(today_str):
            mem_bars = aggregator.get_today_bars([norm_sym], req_start_s, req_end_s)
            if mem_bars:
                return mem_bars

    # 2. 检查按标的 Parquet 缓存覆盖情况（盘后要求覆盖至 15:00:00，防误返回盘中半截快照）
    c_min, c_max, c_cnt = storage.symbol_range(norm_sym, asset_type, freq)
    after_close_or_finalized = (now_bj.hour > 15 or (now_bj.hour == 15 and now_bj.minute >= 5)) or aggregator.has_full_day_coverage(today_str)
    cache_covers_start = bool(c_min and c_min[:10] <= req_start_s[:10])
    end_day_s = eff_end.strftime("%Y-%m-%d")
    target_end_s = min(req_end_s, f"{end_day_s} 15:00:00")
    if end_day_s < today_str:
        cache_covers_end = bool(c_max and c_max >= target_end_s)
    elif after_close_or_finalized:
        today_close_target = min(req_end_s, f"{today_str} 15:00:00")
        cache_covers_end = bool(c_max and c_max >= today_close_target)
    else:
        cache_covers_end = False

    if c_cnt > 0 and cache_covers_start and cache_covers_end:
        return storage.read_symbol_bars(norm_sym, asset_type, freq, eff_start, eff_end)

    if _is_neg_cached(norm_sym, freq, today_str):
        return storage.read_symbol_bars(norm_sym, asset_type, freq, eff_start, eff_end)

    # 3. 联网拉取
    pulled: list[dict] = []
    upstream_ok = True
    async with _HTTP_SEMAPHORE:
        if freq == "1m":
            if req_start_s[:10] >= today_str and not is_bulk:
                qq_today = await http_sources.fetch_qq_intraday_1m(norm_sym)
                if qq_today and any(b["datetime"][:10] == today_str for b in qq_today):
                    pulled = qq_today
                else:
                    pulled, upstream_ok = await http_sources.fetch_qq_5d_1m_result(norm_sym)
                    if not pulled:
                        pulled, em_ok = await http_sources.fetch_eastmoney_1m_recent_result(norm_sym, ndays=1)
                        upstream_ok = True if pulled else (upstream_ok and em_ok)
            else:
                pulled, upstream_ok = await http_sources.fetch_qq_5d_1m_result(norm_sym)
                # 批量同步时不再让大量退市/停牌股去撞慢速东财断连重试；单股/小批量看盘才走东财兜底
                if not pulled and not is_bulk:
                    pulled, em_ok = await http_sources.fetch_eastmoney_1m_recent_result(norm_sym, ndays=5)
                    upstream_ok = True if pulled else (upstream_ok and em_ok)
                    if not pulled:
                        pulled = await http_sources.fetch_qq_intraday_1m(norm_sym)
                        if pulled:
                            upstream_ok = True
        else:
            pulled, sina_ok = await http_sources.fetch_sina_kline_result(norm_sym, freq=freq, datalen=1970)
            upstream_ok = sina_ok
            if not pulled and not is_bulk:
                pulled, em_ok = await http_sources.fetch_eastmoney_kline_result(norm_sym, freq=freq, limit=1000)
                upstream_ok = upstream_ok and em_ok
            if not pulled:
                pulled, qq_ok = await http_sources.fetch_qq_mkline_result(norm_sym, freq=freq, count=640)
                upstream_ok = qq_ok if pulled else (upstream_ok and qq_ok)
            if pulled:
                upstream_ok = True

    # 4. 合并当日内存聚合 bar（仅补齐外网尚未落出的最新分钟，避免用 8s 快照覆盖精确分时）
    if freq == "1m" and req_end_s[:10] >= today_str:
        mem_today = aggregator.get_today_bars([norm_sym])
        if mem_today:
            pulled_dts = {b["datetime"] for b in pulled}
            for mb in mem_today:
                if mb["datetime"] not in pulled_dts:
                    pulled.append(mb)

    if not pulled:
        if upstream_ok:
            _mark_neg_cached(norm_sym, freq, today_str)
        return storage.read_symbol_bars(norm_sym, asset_type, freq, eff_start, eff_end)

    # 大批量同步且仅需短期 1m 时，若今日已有日分区，只更新小批量/多周期缓存避免 5800 次小文件写放大
    if not is_bulk or freq != "1m":
        storage.upsert_symbol_bars(norm_sym, asset_type, freq, pulled)
        merged = storage.read_symbol_bars(norm_sym, asset_type, freq, eff_start, eff_end)
        if merged:
            return merged

    dedup: dict[str, dict] = {}
    for b in pulled:
        dedup[b["datetime"]] = b
    ordered = [dedup[k] for k in sorted(dedup)]
    return _filter_range(ordered, req_start_s, req_end_s)


def _iter_weekdays(start_day: str, end_day: str) -> list[str]:
    d = datetime.strptime(start_day, "%Y-%m-%d").date()
    end_d = datetime.strptime(end_day, "%Y-%m-%d").date()
    out: list[str] = []
    while d <= end_d:
        if d.weekday() < 5:
            out.append(d.strftime("%Y-%m-%d"))
        d += timedelta(days=1)
    return out


async def _try_local_1m_fastpath(
    norm_syms: list[str],
    req_start_s: str,
    req_end_s: str,
    today_str: str,
    now_bj: datetime,
    *,
    is_bulk: bool = False,
) -> list[dict] | None:
    """若请求窗口内真实交易日已被本地覆盖（或批量超出免费5日窗且近5日已全封账），纯本地秒返。"""
    global _LAST_GAP_WARN_TS
    start_day = req_start_s[:10]
    end_day = min(req_end_s[:10], today_str)
    if start_day > end_day:
        return []

    def _has_local_mem_for_day(day_s: str) -> bool:
        if day_s == today_str and is_intraday_session_active(now_bj):
            return aggregator.has_intraday_coverage(day_s, now_bj)
        return aggregator.has_memory_coverage(day_s)

    recent_days = await http_sources.fetch_recent_trading_days()
    recent_window = set(recent_days or [])

    def _is_local_day_usable(day_s: str) -> bool:
        # 近 5 日可自愈窗口内强制校验健康度，避免残缺封账分区通过快路径静默漏股
        if not recent_window or day_s in recent_window:
            return is_day_partition_healthy(day_s, store=storage)
        return storage.is_day_finalized(day_s)

    if recent_days and start_day >= recent_days[0]:
        target_days = [d for d in recent_days if start_day <= d <= end_day]
        if end_day == today_str and is_intraday_session_active(now_bj) and today_str not in target_days:
            target_days.append(today_str)
    elif is_bulk and recent_days and start_day < recent_days[0]:
        avail_days = [d for d in recent_days if d <= end_day]
        if end_day == today_str and is_intraday_session_active(now_bj) and today_str not in avail_days:
            avail_days.append(today_str)
        if not avail_days:
            return []
        if all(_has_local_mem_for_day(d) or _is_local_day_usable(d) for d in avail_days):
            now_ts = time.time()
            if (now_ts - _LAST_GAP_WARN_TS) >= 60.0:
                _LAST_GAP_WARN_TS = now_ts
                logger.warning(
                    "批量 1m 起点 %s 早于免费上游 5 日窗 (%s)，直接从本地已封账近 5 日 (%s~%s) 快速返回，避免无效外网穿透",
                    start_day, recent_days[0], avail_days[0], avail_days[-1],
                )
            target_days = avail_days
        else:
            return None
    else:
        if (datetime.strptime(end_day, "%Y-%m-%d") - datetime.strptime(start_day, "%Y-%m-%d")).days > 14:
            return None
        target_days = _iter_weekdays(start_day, end_day)

    if not target_days:
        return []

    plan: list[tuple[str, str]] = []
    for day_s in target_days:
        if day_s == start_day and req_start_s[11:] > "15:00:00":
            continue
        if day_s == req_end_s[:10] and req_end_s[11:] < "09:30:00":
            continue

        if _has_local_mem_for_day(day_s):
            plan.append((day_s, "mem"))
        elif _is_local_day_usable(day_s):
            plan.append((day_s, "disk"))
        else:
            return None

    if not plan:
        return []

    rows: list[dict] = []
    for day_s, src in plan:
        if src == "mem":
            day_rows = aggregator.get_day_bars(day_s, norm_syms, req_start_s, req_end_s)
        else:
            day_rows = await asyncio.to_thread(
                storage.read_day_1m, day_s, norm_syms, req_start_s, req_end_s
            )
        if not is_bulk:
            day_found = {r["symbol"] for r in day_rows}
            if any(s not in day_found for s in norm_syms):
                return None
        rows.extend(day_rows)

    rows.sort(key=lambda r: (r["symbol"], r["datetime"]))
    return rows


async def handle_minute(payload: dict) -> list[dict]:
    if qmt_bridge.enabled:
        qmt_rows = await qmt_bridge.forward("minute", payload)
        if qmt_rows:
            return qmt_rows

    symbols = payload.get("symbols") or []
    if isinstance(symbols, str):
        symbols = [s.strip() for s in symbols.split(",") if s.strip()]
    if not symbols:
        return []

    norm_syms = [normalize_symbol(s) for s in symbols]
    start_time = parse_dt_param(payload.get("start_time"))
    end_time = parse_dt_param(payload.get("end_time"))
    asset_type = payload.get("asset_type")
    freq = str(payload.get("freq") or "1m").lower()
    if freq not in ("1m", "5m", "15m", "30m", "60m"):
        freq = "1m"

    now_bj = datetime.now(_BJ_TZ).replace(tzinfo=None)
    today_str = now_bj.strftime("%Y-%m-%d")
    eff_end = end_time or now_bj
    eff_start = start_time or (eff_end - timedelta(days=5))
    req_start_s = eff_start.strftime("%Y-%m-%d %H:%M:%S")
    req_end_s = eff_end.strftime("%Y-%m-%d %H:%M:%S")
    is_bulk = len(norm_syms) > 5

    # 极速批量路径: 请求窗口内全部交易日均已由本地内存/封账日分区覆盖时，纯本地返回（0 联网、0 写盘）
    if freq == "1m":
        fast_rows = await _try_local_1m_fastpath(
            norm_syms, req_start_s, req_end_s, today_str, now_bj, is_bulk=is_bulk
        )
        if fast_rows is not None:
            return fast_rows

    results = await asyncio.gather(*(
        _fetch_single_symbol_minute(sym, start_time, end_time, asset_type, freq, is_bulk=is_bulk)
        for sym in norm_syms
    ))
    merged: list[dict] = []
    for rows in results:
        merged.extend(rows)
    return merged


async def handle_full_minute(payload: dict) -> list[dict]:
    if qmt_bridge.enabled:
        qmt_rows = await qmt_bridge.forward("full_minute", payload)
        if qmt_rows:
            return qmt_rows

    symbols = payload.get("symbols") or []
    if isinstance(symbols, str):
        symbols = [s.strip() for s in symbols.split(",") if s.strip()]
    norm_syms = [normalize_symbol(s) for s in symbols] if symbols else []

    now_bj = datetime.now(_BJ_TZ).replace(tzinfo=None)
    today_str = now_bj.strftime("%Y-%m-%d")
    start_dt = parse_dt_param(payload.get("start_time"))
    end_dt = parse_dt_param(payload.get("end_time"))
    req_day = start_dt.strftime("%Y-%m-%d") if start_dt else today_str
    req_start_s = start_dt.strftime("%Y-%m-%d %H:%M:%S") if start_dt else f"{req_day} 00:00:00"
    req_end_s = end_dt.strftime("%Y-%m-%d %H:%M:%S") if end_dt else f"{req_day} 23:59:59"

    need_full_hit = 0 < len(norm_syms) <= 5

    if req_day == today_str:
        if aggregator.has_intraday_coverage(today_str, now_bj) or aggregator.has_memory_coverage(today_str):
            bars = aggregator.get_today_bars(norm_syms or None, req_start_s, req_end_s)
            if bars and (not need_full_hit or all(s in {r["symbol"] for r in bars} for s in norm_syms)):
                return bars
        if is_day_partition_healthy(today_str, store=storage):
            rows = await asyncio.to_thread(
                storage.read_day_1m, today_str, norm_syms or None, req_start_s, req_end_s
            )
            if rows and (not need_full_hit or all(s in {r["symbol"] for r in rows} for s in norm_syms)):
                return rows
    elif storage.is_day_finalized(req_day):
        rows = await asyncio.to_thread(
            storage.read_day_1m, req_day, norm_syms or None, req_start_s, req_end_s
        )
        if rows and (not need_full_hit or all(s in {r["symbol"] for r in rows} for s in norm_syms)):
            return rows

    # 绝不回灌历史昨日数据冒充今日；大批量修复轮无今日完整数据时直接返回 [] 交由 TSP 空轮重试
    if need_full_hit:
        eff_start = start_dt or datetime.strptime(f"{req_day} 00:00:00", "%Y-%m-%d %H:%M:%S")
        eff_end = end_dt or datetime.strptime(f"{req_day} 23:59:59", "%Y-%m-%d %H:%M:%S")
        asset_type = payload.get("asset_type")
        results = await asyncio.gather(*(
            _fetch_single_symbol_minute(s, eff_start, eff_end, asset_type, "1m", is_bulk=False)
            for s in norm_syms
        ))
        out: list[dict] = []
        for r in results:
            out.extend(r)
        return out
    return []


async def handle_realtime(payload: dict) -> list[dict]:
    if qmt_bridge.enabled:
        qmt_rows = await qmt_bridge.forward("realtime", payload)
        if qmt_rows:
            return qmt_rows

    symbols = payload.get("symbols") or []
    if isinstance(symbols, str):
        symbols = [s.strip() for s in symbols.split(",") if s.strip()]

    if symbols:
        return await http_sources.fetch_qq_quotes_batch(symbols, batch_size=60, concurrency=8)

    cached = aggregator.get_cached_quotes(max_age_sec=12.0)
    if cached:
        return cached
    return await aggregator.refresh_full_quotes_once()


async def handle_depth5(payload: dict) -> list[dict]:
    if qmt_bridge.enabled:
        qmt_rows = await qmt_bridge.forward("depth5", payload)
        if qmt_rows:
            return qmt_rows

    symbols = payload.get("symbols") or []
    if isinstance(symbols, str):
        symbols = [s.strip() for s in symbols.split(",") if s.strip()]
    if not symbols:
        return []

    quotes = await http_sources.fetch_qq_quotes_batch(symbols, batch_size=60, concurrency=8)
    return [
        {
            "symbol": q["symbol"],
            "asks": q.get("asks") or [],
            "bids": q.get("bids") or [],
            **({"timestamp": q["timestamp"]} if q.get("timestamp") is not None else {}),
        }
        for q in quotes
    ]


def _is_quote_cache_valid(quotes_ts: float, now_bj: datetime, max_age_sec: float = 60.0) -> bool:
    """校验快照缓存是否新鲜且未跨越 15:00:00 / 15:00:05 收盘临界点。"""
    if quotes_ts <= 0 or (time.time() - quotes_ts) > max_age_sec:
        return False
    cache_bj = datetime.fromtimestamp(quotes_ts, tz=_BJ_TZ).replace(tzinfo=None)
    if cache_bj.date() != now_bj.date():
        return False
    for sec in (0, 5):
        close_cutoff = now_bj.replace(hour=15, minute=0, second=sec, microsecond=0)
        if cache_bj < close_cutoff <= now_bj:
            return False
    return True


async def handle_daily(payload: dict) -> list[dict]:
    """免费日 K 路由: 最新交易日走腾讯全市场快照极速 O(1) 返回；历史多日走腾讯 newfqkline + 负缓存。"""
    if qmt_bridge.enabled:
        qmt_rows = await qmt_bridge.forward("daily", payload)
        if qmt_rows:
            return qmt_rows

    symbols = payload.get("symbols") or []
    if isinstance(symbols, str):
        symbols = [s.strip() for s in symbols.split(",") if s.strip()]
    if not symbols:
        return []

    norm_syms = [normalize_symbol(s) for s in symbols]
    now_bj = datetime.now(_BJ_TZ).replace(tzinfo=None)
    today_str = now_bj.strftime("%Y-%m-%d")

    start_dt = parse_dt_param(payload.get("start_time"))
    end_dt = parse_dt_param(payload.get("end_time"))
    end_date = end_dt.strftime("%Y-%m-%d") if end_dt else today_str
    start_date = start_dt.strftime("%Y-%m-%d") if start_dt else end_date
    if start_date > end_date:
        return []

    recent_days = await http_sources.fetch_recent_trading_days()
    cal_fresh = bool(recent_days) and not http_sources.cal_is_stale
    latest_trade_date = recent_days[-1] if cal_fresh else None
    hhmm_now = now_bj.hour * 100 + now_bj.minute
    is_live_session = is_intraday_session_active(now_bj)
    # 节假日周一~周五 09:35~15:05 且日历新鲜确认今日休市时，按非交易时段短路
    if is_live_session and cal_fresh and hhmm_now >= 935 and today_str not in recent_days:
        is_live_session = False

    # 1. 仅在交易日历新鲜时，非交易窗口内请求最新交易日之后的空白日期才短路返回空
    if cal_fresh and latest_trade_date and start_date > latest_trade_date and not is_live_session:
        return []

    # 2. 最新交易日极速快照通道（覆盖当日盘后、隔天凌晨 [昨, 今]、周末、节假日补同步）
    snap_target = (
        today_str
        if (is_live_session and start_date == end_date == today_str)
        else latest_trade_date
    )
    if snap_target and start_date == snap_target and end_date >= snap_target:
        quotes, q_ts = aggregator.get_cached_quotes_with_ts()
        if not quotes or not _is_quote_cache_valid(q_ts, now_bj, max_age_sec=60.0):
            async with _DAILY_QUOTE_LOCK:
                quotes, q_ts = aggregator.get_cached_quotes_with_ts()
                if not quotes or not _is_quote_cache_valid(q_ts, now_bj, max_age_sec=60.0):
                    quotes = await aggregator.refresh_full_quotes_once()
        valid_snap_cnt = (
            sum(1 for q in quotes if q.get("trade_date") == snap_target and (q.get("volume") or 0) > 0)
            if quotes
            else 0
        )
        if quotes and valid_snap_cnt >= _MIN_DAILY_SNAPSHOT_VALID:
            qmap = {q["symbol"]: q for q in quotes}
            missing_from_qmap = [sym for sym in norm_syms if sym not in qmap]
            if 0 < len(missing_from_qmap) <= 600:
                extra_quotes = await http_sources.fetch_qq_quotes_batch(
                    missing_from_qmap, batch_size=60, concurrency=8
                )
                if extra_quotes:
                    for eq in extra_quotes:
                        qmap[eq["symbol"]] = eq
                    logger.info(
                        "快照日 K 定向自愈漏抓标的: requested=%d, healed=%d",
                        len(missing_from_qmap), len(extra_quotes),
                    )
            out: list[dict] = []
            for sym in norm_syms:
                q = qmap.get(sym)
                if not q or q.get("trade_date") != snap_target:
                    continue
                open_p = q.get("open") or 0.0
                close_p = q.get("last_price") or 0.0
                vol = q.get("volume") or 0.0
                if open_p <= 0 or close_p <= 0 or vol <= 0:
                    continue
                out.append({
                    "symbol": sym,
                    "date": snap_target,
                    "open": open_p,
                    "high": q.get("high") or close_p,
                    "low": q.get("low") or close_p,
                    "close": close_p,
                    "volume": round(float(vol), 2),
                    "amount": round(float(q.get("amount") or 0.0), 2),
                    "quote_ts": q.get("timestamp"),
                })
            return out
        if quotes:
            logger.warning("快照日 K 有效标的数量不足 (%d < %d), 跳过快照快路径", valid_snap_cnt, _MIN_DAILY_SNAPSHOT_VALID)

    # 3. 历史多日或非今日日期: 并发拉取腾讯不复权日 K 并启用安全负缓存（已下线 Baostock）
    neg_freq = f"daily:{start_date}:{end_date}"

    async def _pull_one(sym: str) -> list[dict]:
        if _is_neg_cached(sym, neg_freq, today_str):
            return []
        async with _HTTP_SEMAPHORE:
            rows, ok = await http_sources.fetch_qq_daily_result(sym, start_date, end_date)
            if not rows and ok:
                _mark_neg_cached(sym, neg_freq, today_str)
            return rows

    results = await asyncio.gather(*(_pull_one(s) for s in norm_syms))
    merged: list[dict] = []
    for rows in results:
        merged.extend(rows)
    return merged
