"""盘中全市场快照实时聚合 1m K 线（O(1) 二级索引）+ 盘后校准守护任务。"""
from __future__ import annotations

import asyncio
import ctypes
import gc
import logging
import threading
import time
from collections import defaultdict
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import polars as pl

from app.config import settings
from app.providers.http_sources import http_sources
from app.storage import storage
from app.symbols import registry

logger = logging.getLogger(__name__)

_BJ_TZ = ZoneInfo("Asia/Shanghai")
_MIN_FINALIZE_SYMBOLS = 4000
_MIN_FINALIZE_ROWS = 800_000
_MIN_BARS_PER_FULL_SYMBOL = 235
_MIN_FULL_SYMBOL_RATIO = 0.95
_MIN_CLOSE_BAR_RATIO = 0.95
_MIN_BASELINE_COVERAGE_RATIO = 0.98
_MIN_REGISTRY_COVERAGE_RATIO = 0.90
_MIN_FULL_QUOTES_COUNT = 3000
_MIN_FINALIZE_SH = 1000
_MIN_FINALIZE_SZ = 1000
_MIN_FINALIZE_BJ = 100
_RECONCILE_CHUNK_SIZE = 400
_RECONCILE_EMPTY_SKIP_TTL_SEC = 6 * 3600.0
_RECONCILE_EMPTY_STREAK_TO_SKIP = 2


def _trim_malloc() -> None:
    """触发 GC 并尝试让 glibc 立即向内核归还空闲堆内存页。"""
    gc.collect()
    try:
        libc = ctypes.CDLL("libc.so.6")
        libc.malloc_trim(0)
    except Exception:  # noqa: BLE001
        pass


def _bj_now() -> datetime:
    return datetime.now(_BJ_TZ).replace(tzinfo=None)


def is_trading_window(now: datetime) -> bool:
    if now.weekday() >= 5:
        return False
    hhmm = now.hour * 100 + now.minute
    return (925 <= hhmm <= 1132) or (1258 <= hhmm <= 1503)


def is_intraday_session_active(now: datetime) -> bool:
    """交易日盘中完整生命周期（含 11:33~12:57 午休与 15:03~15:05 收盘缓冲），期间不得清空当日内存分时。"""
    if now.weekday() >= 5:
        return False
    hhmm = now.hour * 100 + now.minute
    return 925 <= hhmm <= 1505


def expected_intraday_slots(now: datetime) -> int:
    """按北京时间计算当日此刻理论上已应累计的 1m 槽位数（0~240）。"""
    hhmm = now.hour * 100 + now.minute
    if hhmm < 931:
        return 0
    if hhmm <= 1130:
        return (now.hour - 9) * 60 + (now.minute - 30)
    if hhmm <= 1300:
        return 120
    if hhmm <= 1500:
        return 120 + (now.hour - 13) * 60 + now.minute
    return 240


def finalizable_trading_days(recent_days: list[str], now: datetime) -> list[str]:
    """仅返回已收盘可安全封账的交易日（盘中绝不提前封账当日）。"""
    today_str = now.strftime("%Y-%m-%d")
    hhmm = now.hour * 100 + now.minute
    out: list[str] = []
    for d in recent_days:
        if d < today_str or (d == today_str and hhmm >= 1506):
            out.append(d)
    return out


def check_day_1m_completeness(day_str: str, day_bars: list[dict] | pl.DataFrame) -> tuple[bool, dict]:
    """校验单日全市场 1m 数据是否达到封账标准（标的数、总行数、每股满根率、三市场下限、收盘 15:00 占比）。"""
    close_anchor = f"{day_str} 15:00:00"
    if isinstance(day_bars, pl.DataFrame):
        row_cnt = day_bars.height
        if row_cnt == 0:
            unique_syms = 0
            full_syms = 0
            close_syms = 0
            sh_syms = sz_syms = bj_syms = 0
            max_dt = ""
        else:
            per_sym_df = day_bars.group_by("symbol").agg([
                pl.len().alias("cnt"),
                (pl.col("datetime").max() >= close_anchor).alias("has_close"),
            ])
            unique_syms = per_sym_df.height
            full_syms = per_sym_df.filter(pl.col("cnt") >= _MIN_BARS_PER_FULL_SYMBOL).height
            close_syms = per_sym_df.filter(pl.col("has_close")).height
            sh_syms = per_sym_df.filter(pl.col("symbol").str.ends_with(".SH")).height
            sz_syms = per_sym_df.filter(pl.col("symbol").str.ends_with(".SZ")).height
            bj_syms = per_sym_df.filter(pl.col("symbol").str.ends_with(".BJ")).height
            max_dt_val = day_bars["datetime"].max()
            max_dt = str(max_dt_val) if max_dt_val is not None else ""
    else:
        per_sym: dict[str, int] = defaultdict(int)
        sym_max_dt: dict[str, str] = {}
        max_dt = ""
        for b in day_bars:
            sym = b.get("symbol")
            dt_s = b.get("datetime") or ""
            if sym:
                per_sym[sym] += 1
                if dt_s > sym_max_dt.get(sym, ""):
                    sym_max_dt[sym] = dt_s
            if dt_s > max_dt:
                max_dt = dt_s
        unique_syms = len(per_sym)
        row_cnt = len(day_bars)
        full_syms = sum(1 for c in per_sym.values() if c >= _MIN_BARS_PER_FULL_SYMBOL)
        close_syms = sum(1 for mdt in sym_max_dt.values() if mdt >= close_anchor)
        sh_syms = sum(1 for s in per_sym if s.endswith(".SH"))
        sz_syms = sum(1 for s in per_sym if s.endswith(".SZ"))
        bj_syms = sum(1 for s in per_sym if s.endswith(".BJ"))

    full_ratio = (full_syms / unique_syms) if unique_syms else 0.0
    close_ratio = (close_syms / unique_syms) if unique_syms else 0.0
    has_close_bar = close_ratio >= _MIN_CLOSE_BAR_RATIO
    ok = (
        unique_syms >= _MIN_FINALIZE_SYMBOLS
        and row_cnt >= _MIN_FINALIZE_ROWS
        and full_syms >= _MIN_FINALIZE_SYMBOLS
        and full_ratio >= _MIN_FULL_SYMBOL_RATIO
        and sh_syms >= _MIN_FINALIZE_SH
        and sz_syms >= _MIN_FINALIZE_SZ
        and bj_syms >= _MIN_FINALIZE_BJ
        and has_close_bar
    )
    return ok, {
        "symbols": unique_syms,
        "rows": row_cnt,
        "full_symbols": full_syms,
        "full_ratio": round(full_ratio, 4),
        "close_symbols": close_syms,
        "close_ratio": round(close_ratio, 4),
        "exchanges": {"SH": sh_syms, "SZ": sz_syms, "BJ": bj_syms},
        "max_dt": max_dt,
        "has_close_bar": has_close_bar,
    }


def _registry_exchange_counts() -> dict[str, int]:
    all_syms = registry.all_symbols(include_etf=True, include_index=True)
    counts = {"SH": 0, "SZ": 0, "BJ": 0, "total": len(all_syms)}
    for s in all_syms:
        if s.endswith(".SH"):
            counts["SH"] += 1
        elif s.endswith(".SZ"):
            counts["SZ"] += 1
        elif s.endswith(".BJ"):
            counts["BJ"] += 1
    return counts


def _meets_dynamic_coverage(counts: dict[str, int], ref_counts: dict[str, int], reg_counts: dict[str, int]) -> bool:
    """校验三市场标的数是否同时满足近期健康基线 (>=98%) 与当前维表兜底 (>=90%)。"""
    for k in ("total", "SH", "SZ", "BJ"):
        base = ref_counts.get(k, 0)
        if base >= 100 and counts.get(k, 0) < int(base * _MIN_BASELINE_COVERAGE_RATIO):
            return False
    for ex in ("SH", "SZ", "BJ"):
        reg_cnt = reg_counts.get(ex, 0)
        if reg_cnt >= 100 and counts.get(ex, 0) < int(reg_cnt * _MIN_REGISTRY_COVERAGE_RATIO):
            return False
    return True


def is_day_partition_healthy(
    day_str: str,
    ref_counts: dict[str, int] | None = None,
    reg_counts: dict[str, int] | None = None,
    store=None,
) -> bool:
    """校验已封账日分区是否存在且三市场达到绝对下限与动态相对基线（防缺 225 只指数/北交所漏自愈）。"""
    st = store if store is not None else storage
    if not st.is_day_finalized(day_str):
        return False
    counts = st.day_exchange_counts(day_str)
    if not counts:
        return False
    if not (
        counts["total"] >= _MIN_FINALIZE_SYMBOLS
        and counts["SH"] >= _MIN_FINALIZE_SH
        and counts["SZ"] >= _MIN_FINALIZE_SZ
        and counts["BJ"] >= _MIN_FINALIZE_BJ
    ):
        return False
    ref = ref_counts if ref_counts is not None else st.reference_exchange_counts()
    reg = reg_counts if reg_counts is not None else _registry_exchange_counts()
    return _meets_dynamic_coverage(counts, ref, reg)


def partition_health_summary() -> dict:
    """供 /health 汇报各日分区三市场标的数与健康状态。"""
    ref = storage.reference_exchange_counts()
    reg = _registry_exchange_counts()
    days: dict[str, dict] = {}
    for p in sorted(storage._daily_dir.glob("*.parquet")):
        day_s = p.stem
        if len(day_s) != 10:
            continue
        counts = storage.day_exchange_counts(day_s)
        healthy = is_day_partition_healthy(day_s, ref_counts=ref, reg_counts=reg)
        days[day_s] = {
            "healthy": healthy,
            "finalized": storage.is_day_finalized(day_s),
            "counts": counts,
        }
    return {"reference_counts": ref, "days": days}


def _minute_slot_from_ts(ts_ms: int, fallback_day: str) -> str | None:
    dt = datetime.fromtimestamp(ts_ms / 1000.0, tz=_BJ_TZ).replace(tzinfo=None)
    if dt.strftime("%Y-%m-%d") != fallback_day:
        return None
    hhmm = dt.hour * 100 + dt.minute
    if 925 <= hhmm <= 930:
        slot = dt.replace(hour=9, minute=31, second=0, microsecond=0)
    elif 931 <= hhmm < 1130:
        slot = dt.replace(second=0, microsecond=0) + timedelta(minutes=1)
    elif 1130 <= hhmm <= 1132:
        slot = dt.replace(hour=11, minute=30, second=0, microsecond=0)
    elif 1258 <= hhmm <= 1300:
        slot = dt.replace(hour=13, minute=1, second=0, microsecond=0)
    elif 1301 <= hhmm < 1500:
        slot = dt.replace(second=0, microsecond=0) + timedelta(minutes=1)
    elif 1500 <= hhmm <= 1503:
        slot = dt.replace(hour=15, minute=0, second=0, microsecond=0)
    else:
        return None
    return slot.strftime("%Y-%m-%d %H:%M:%S")


class IntradayAggregator:
    """盘中全市场分钟聚合与 O(1) 按标的查询缓存。"""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._day: str = ""
        # 二级索引: symbol -> {datetime_str: bar}，避免单股/批量扫描全表 190 万条
        self._bars: dict[str, dict[str, dict]] = {}
        self._slots_seen: set[str] = set()
        self._prev_cum: dict[str, tuple[float, float]] = {}
        self._latest_quotes: dict[str, dict] = {}
        self._latest_quotes_ts: float = 0.0
        self._running = False
        self._task: asyncio.Task | None = None
        self._reconciling = False
        self._last_reconcile_attempt_ts: float = 0.0
        self._reconcile_fail_streak: int = 0
        self._reconcile_skip_day: str = ""
        self._reconcile_empty_streak: dict[str, int] = {}
        self._reconcile_empty_skip_until: dict[str, float] = {}

    def _reset_if_new_day(self, day_str: str) -> None:
        if self._day != day_str:
            self._day = day_str
            self._bars.clear()
            self._slots_seen.clear()
            self._prev_cum.clear()

    def has_memory_coverage(self, day_str: str) -> bool:
        with self._lock:
            return self._day == day_str and len(self._slots_seen) >= 238 and len(self._bars) >= _MIN_FINALIZE_SYMBOLS

    def has_intraday_coverage(self, day_str: str, now: datetime | None = None) -> bool:
        """校验当日内存是否从早盘起连续覆盖至今（未因午休清空、晚开机或中途休眠丢失段）。"""
        cur = now or _bj_now()
        if cur.strftime("%Y-%m-%d") != day_str:
            return self.has_memory_coverage(day_str)
        expected = expected_intraday_slots(cur)
        if expected <= 0:
            return False
        hhmm = cur.hour * 100 + cur.minute
        with self._lock:
            if self._day != day_str or len(self._bars) < _MIN_FINALIZE_SYMBOLS or not self._slots_seen:
                return False
            min_slot = min(self._slots_seen)
            max_slot = max(self._slots_seen)
            if min_slot > f"{day_str} 09:33:00":
                return False
            if len(self._slots_seen) < max(1, expected - 3):
                return False
            if hhmm >= 1305 and max_slot < f"{day_str} 13:01:00":
                return False
            return True

    def should_release_memory(self, now: datetime) -> bool:
        """判断此刻释放 _bars 是否安全：盘中（含午休）绝不释放当日内存，仅跨日/封账后/16点后释放。"""
        with self._lock:
            if not self._bars:
                return False
            cur_day = self._day
        today_str = now.strftime("%Y-%m-%d")
        if cur_day != today_str:
            return True
        if is_intraday_session_active(now):
            return False
        return storage.is_day_finalized(cur_day) or (now.hour >= 16)

    def _release_memory_if_safe(self, now: datetime) -> bool:
        if not self.should_release_memory(now):
            return False
        with self._lock:
            self._day = ""
            self._bars.clear()
            self._slots_seen.clear()
            self._prev_cum.clear()
        _trim_malloc()
        return True

    def has_full_day_coverage(self, day_str: str) -> bool:
        return self.has_memory_coverage(day_str) or storage.is_day_finalized(day_str)

    def ingest_quotes(self, quotes: list[dict]) -> None:
        now = _bj_now()
        day_str = now.strftime("%Y-%m-%d")
        now_ts = time.time()
        hhmm = now.hour * 100 + now.minute
        with self._lock:
            gap_sec = (now_ts - self._latest_quotes_ts) if self._latest_quotes_ts > 0 else 0.0
            is_resume = gap_sec > 90.0
            if quotes:
                for q in quotes:
                    self._latest_quotes[q["symbol"]] = q
                self._latest_quotes_ts = now_ts

            if not is_trading_window(now):
                return

            self._reset_if_new_day(day_str)

            for q in quotes:
                sym = q["symbol"]
                last = q.get("last_price")
                if last is None or last <= 0:
                    continue
                slot = _minute_slot_from_ts(int(q.get("timestamp") or int(now_ts * 1000)), day_str)
                if not slot:
                    continue
                cum_vol = float(q.get("volume") or 0.0)
                cum_amt = float(q.get("amount") or 0.0)
                # 09:32 后冷启动首帧或休眠超过 90 秒恢复时，仅同步累计基线，避免把历史累计量压进单根 1m K 线
                if (sym not in self._prev_cum or is_resume) and hhmm >= 932:
                    self._prev_cum[sym] = (cum_vol, cum_amt)
                    continue
                prev_vol, prev_amt = self._prev_cum.get(sym, (0.0, 0.0))
                if cum_vol >= prev_vol:
                    delta_vol = cum_vol - prev_vol
                    next_vol = cum_vol
                else:
                    delta_vol = 0.0
                    next_vol = prev_vol
                if cum_amt >= prev_amt:
                    delta_amt = cum_amt - prev_amt
                    next_amt = cum_amt
                else:
                    delta_amt = 0.0
                    next_amt = prev_amt
                self._prev_cum[sym] = (next_vol, next_amt)

                sym_map = self._bars.get(sym)
                if sym_map is None:
                    sym_map = {}
                    self._bars[sym] = sym_map

                bar = sym_map.get(slot)
                if bar is None:
                    sym_map[slot] = {
                        "symbol": sym,
                        "datetime": slot,
                        "open": last,
                        "high": last,
                        "low": last,
                        "close": last,
                        "volume": round(delta_vol, 2),
                        "amount": round(delta_amt, 2),
                    }
                else:
                    bar["high"] = max(bar["high"], last)
                    bar["low"] = min(bar["low"], last)
                    bar["close"] = last
                    bar["volume"] = round(bar["volume"] + delta_vol, 2)
                    bar["amount"] = round(bar["amount"] + delta_amt, 2)
                self._slots_seen.add(slot)

    def get_cached_quotes_with_ts(self) -> tuple[list[dict] | None, float]:
        with self._lock:
            if not self._latest_quotes:
                return None, 0.0
            return list(self._latest_quotes.values()), self._latest_quotes_ts

    def get_cached_quotes(self, max_age_sec: float = 12.0) -> list[dict] | None:
        quotes, ts = self.get_cached_quotes_with_ts()
        if not quotes or (time.time() - ts) > max_age_sec:
            return None
        return quotes

    def get_day_bars(
        self,
        day_str: str,
        symbols: list[str] | None = None,
        start_s: str | None = None,
        end_s: str | None = None,
    ) -> list[dict]:
        rows: list[dict] = []
        with self._lock:
            if self._day != day_str or not self._bars:
                return []
            if symbols:
                for sym in symbols:
                    sym_map = self._bars.get(sym)
                    if not sym_map:
                        continue
                    for dt_s, bar in sym_map.items():
                        if start_s and dt_s < start_s:
                            continue
                        if end_s and dt_s > end_s:
                            continue
                        rows.append(bar)
            else:
                for sym_map in self._bars.values():
                    for dt_s, bar in sym_map.items():
                        if start_s and dt_s < start_s:
                            continue
                        if end_s and dt_s > end_s:
                            continue
                        rows.append(bar)
        rows.sort(key=lambda r: (r["symbol"], r["datetime"]))
        return rows

    def get_today_bars(
        self,
        symbols: list[str] | None = None,
        start_s: str | None = None,
        end_s: str | None = None,
    ) -> list[dict]:
        return self.get_day_bars(_bj_now().strftime("%Y-%m-%d"), symbols, start_s, end_s)

    def memory_stats(self) -> dict:
        with self._lock:
            total_bars = sum(len(v) for v in self._bars.values())
            return {
                "day": self._day,
                "bars": total_bars,
                "symbols_count": len(self._bars),
                "slots_seen": len(self._slots_seen),
                "cached_quotes": len(self._latest_quotes),
            }

    async def refresh_full_quotes_once(self) -> list[dict]:
        symbols = registry.all_symbols(include_etf=True, include_index=True)
        if not symbols:
            return []
        quotes = await http_sources.fetch_qq_quotes_batch(symbols, batch_size=60, concurrency=12)
        if len(quotes) >= _MIN_FULL_QUOTES_COUNT:
            self.ingest_quotes(quotes)
        elif quotes:
            logger.warning("全市场快照返回数量不足 (%d < %d), 跳过覆盖缓存", len(quotes), _MIN_FULL_QUOTES_COUNT)
        return quotes

    async def reconcile_with_tencent(self, days: int = 5, auto_prune: bool = True, force: bool = False) -> dict:
        """使用腾讯 5 日 1m 接口分批流式校准/按标的并集自愈最近 1~5 个已收盘交易日（含北交所）1m 分区。"""
        if self._reconciling:
            return {"status": "already_running"}
        self._reconciling = True
        t0 = time.perf_counter()
        try:
            # 前置校验 finalized_days.json 可读性：若损坏直接 0 请求熔断
            storage.ensure_finalized_readable()

            today_start = _bj_now().strftime("%Y-%m-%d")
            if today_start != self._reconcile_skip_day:
                self._reconcile_skip_day = today_start
                self._reconcile_empty_streak.clear()
                self._reconcile_empty_skip_until.clear()

            raw_symbols = registry.all_symbols(include_etf=True, include_index=True)
            now_ts = time.time()
            if force:
                symbols = raw_symbols
            else:
                symbols = [s for s in raw_symbols if self._reconcile_empty_skip_until.get(s, 0.0) <= now_ts]
            skipped_empty_syms = len(raw_symbols) - len(symbols)

            bj_symbols_total = sum(1 for s in symbols if s.endswith(".BJ"))
            ndays = max(1, min(days, 5))
            ref_counts = storage.reference_exchange_counts()
            reg_counts = _registry_exchange_counts()
            keep_day_cache: dict[str, bool] = {}

            def _should_keep_day(day_s: str) -> bool:
                cached = keep_day_cache.get(day_s)
                if cached is not None:
                    return cached
                if force or day_s == today_start:
                    keep = True
                else:
                    keep = not is_day_partition_healthy(day_s, ref_counts=ref_counts, reg_counts=reg_counts)
                keep_day_cache[day_s] = keep
                return keep

            sem = asyncio.Semaphore(12)

            async def _pull_qq(sym: str) -> tuple[str, list[dict], bool]:
                async with sem:
                    bars, ok = await http_sources.fetch_qq_5d_1m_result(sym)
                    return sym, bars, ok

            seen_days: set[str] = set()
            day_frames: dict[str, list[pl.DataFrame]] = defaultdict(list)
            bj_syms_ok = 0
            bj_rows_cnt = 0
            chunk_size = max(1, _RECONCILE_CHUNK_SIZE)

            def _convert_chunk(buckets: dict[str, list[dict]]) -> dict[str, pl.DataFrame]:
                return {d: storage._bars_to_df(b) for d, b in buckets.items() if b}

            for idx in range(0, len(symbols), chunk_size):
                chunk_syms = symbols[idx : idx + chunk_size]
                chunk_results = await asyncio.gather(*(_pull_qq(s) for s in chunk_syms))
                chunk_buckets: dict[str, list[dict]] = defaultdict(list)
                for sym, bars, ok in chunk_results:
                    if not bars:
                        # 仅当上游明确 ok=True 返回空时才计入跳过，网络失败 ok=False 绝不拉黑正常标的
                        if not force and ok:
                            streak = self._reconcile_empty_streak.get(sym, 0) + 1
                            self._reconcile_empty_streak[sym] = streak
                            if streak >= _RECONCILE_EMPTY_STREAK_TO_SKIP:
                                self._reconcile_empty_skip_until[sym] = now_ts + _RECONCILE_EMPTY_SKIP_TTL_SEC
                        continue
                    self._reconcile_empty_streak.pop(sym, None)
                    self._reconcile_empty_skip_until.pop(sym, None)
                    if sym.endswith(".BJ"):
                        bj_syms_ok += 1
                        bj_rows_cnt += len(bars)
                    for b in bars:
                        day_s = b["datetime"][:10]
                        seen_days.add(day_s)
                        if _should_keep_day(day_s):
                            chunk_buckets[day_s].append(b)
                del chunk_results
                if chunk_buckets:
                    converted = await asyncio.to_thread(_convert_chunk, chunk_buckets)
                    for day_s, frame in converted.items():
                        day_frames[day_s].append(frame)
                chunk_buckets.clear()

            now = _bj_now()
            today_str = now.strftime("%Y-%m-%d")
            recent_days = sorted(seen_days)[-ndays:]
            target_days = finalizable_trading_days(recent_days, now)
            target_set = set(target_days)
            for stale_day in [d for d in day_frames if d not in target_set]:
                day_frames.pop(stale_day, None)

            def _merge_check_write(day_s: str, frames_list: list[pl.DataFrame]) -> tuple[bool, int, dict, bool]:
                combined = frames_list[0] if len(frames_list) == 1 else pl.concat(frames_list, how="vertical")
                new_df = storage._bars_to_df(combined)
                del combined
                old_df = storage.read_day_df_raw(day_s)
                if old_df is not None and not old_df.is_empty():
                    merged_df = storage._bars_to_df(pl.concat([old_df, new_df], how="vertical_relaxed"))
                    del old_df
                else:
                    merged_df = new_df
                del new_df
                ok_flag, meta_info = check_day_1m_completeness(day_s, merged_df)
                if not ok_flag:
                    return False, 0, meta_info, False
                ex = meta_info.get("exchanges")
                if isinstance(ex, dict):
                    merged_counts = {
                        "SH": ex.get("SH", 0),
                        "SZ": ex.get("SZ", 0),
                        "BJ": ex.get("BJ", 0),
                        "total": meta_info.get("symbols", 0),
                    }
                    dynamic_ok = _meets_dynamic_coverage(merged_counts, ref_counts, reg_counts)
                else:
                    dynamic_ok = True
                if not dynamic_ok:
                    # 仅过基础绝对门槛但未达动态覆盖率基线：若尚未封账则以 finalize=False 暂存，留待下轮并集补齐
                    if not storage.is_day_finalized(day_s):
                        storage.write_day_1m(
                            day_s, merged_df, finalize=False, auto_prune=False, merge_existing=False
                        )
                    return False, 0, meta_info, True
                written_cnt = storage.write_day_1m(
                    day_s, merged_df, finalize=True, auto_prune=auto_prune, merge_existing=False
                )
                return True, written_cnt, meta_info, True

            written_summary: dict[str, int] = {}
            skipped_incomplete: dict[str, tuple[int, int]] = {}
            for day_str in target_days:
                if not force and is_day_partition_healthy(day_str, ref_counts=ref_counts, reg_counts=reg_counts) and day_str != today_str:
                    day_frames.pop(day_str, None)
                    continue
                frames = day_frames.pop(day_str, None)
                if not frames:
                    continue
                ok, cnt, meta, staged = await asyncio.to_thread(_merge_check_write, day_str, frames)
                del frames
                if not ok:
                    logger.warning(
                        "校准数据完整度不足，%s %s (symbols=%d, rows=%d, full=%d, ratio=%.2f%%, close=%.2f%%, exchanges=%s, max_dt=%s)",
                        "仅暂存未封账" if staged else "拒绝封账",
                        day_str,
                        meta["symbols"],
                        meta["rows"],
                        meta["full_symbols"],
                        meta["full_ratio"] * 100.0,
                        meta.get("close_ratio", 0.0) * 100.0,
                        meta.get("exchanges"),
                        meta["max_dt"],
                    )
                    skipped_incomplete[day_str] = (meta["symbols"], meta["rows"])
                    continue
                written_summary[day_str] = cnt

            day_frames.clear()
            self._release_memory_if_safe(now)

            elapsed = round(time.perf_counter() - t0, 1)
            logger.info(
                "全市场 1m 校准完成: written=%s, skipped=%s, bj_syms=%d/%d, bj_rows=%d, skipped_empty_syms=%d, elapsed=%.1fs",
                written_summary, skipped_incomplete, bj_syms_ok, bj_symbols_total, bj_rows_cnt, skipped_empty_syms, elapsed,
            )
            return {
                "status": "ok",
                "written": written_summary,
                "skipped": skipped_incomplete,
                "bj_symbols_ok": bj_syms_ok,
                "bj_symbols_total": bj_symbols_total,
                "bj_rows": bj_rows_cnt,
                "skipped_empty_syms": skipped_empty_syms,
                "elapsed_sec": elapsed,
            }
        finally:
            self._reconciling = False
            _trim_malloc()

    async def _loop(self) -> None:
        logger.info("盘中聚合守护任务已启动 (interval=%ds)", settings.aggregator_interval_sec)
        try:
            registry.refresh_if_needed()
        except Exception as exc:  # noqa: BLE001
            logger.warning("启动预热警告: %s", exc)

        while self._running:
            now = _bj_now()
            try:
                if is_trading_window(now):
                    hhmm = now.hour * 100 + now.minute
                    today_str = now.strftime("%Y-%m-%d")
                    if hhmm >= 935:
                        cal_days = await http_sources.fetch_recent_trading_days()
                        if cal_days and not http_sources.cal_is_stale and today_str not in cal_days:
                            await asyncio.sleep(60)
                            continue
                    await self.refresh_full_quotes_once()
                    await asyncio.sleep(settings.aggregator_interval_sec)
                    continue

                if storage.evict_expired_df_cache() > 0:
                    _trim_malloc()
                self._release_memory_if_safe(now)

                recent_days = await http_sources.fetch_recent_trading_days()
                closed = finalizable_trading_days(recent_days, now)
                if closed:
                    ref_counts = storage.reference_exchange_counts()
                    reg_counts = _registry_exchange_counts()
                    missing = [
                        d for d in closed[-min(5, settings.full_minute_retention_days or 5) :]
                        if not is_day_partition_healthy(d, ref_counts=ref_counts, reg_counts=reg_counts)
                    ]
                    backoff_sec = min(3600.0, 300.0 * (2 ** min(self._reconcile_fail_streak, 4)))
                    if missing and (time.time() - self._last_reconcile_attempt_ts) >= backoff_sec:
                        self._last_reconcile_attempt_ts = time.time()
                        reconcile_days = min(5, settings.full_minute_retention_days or 5)
                        res = await self.reconcile_with_tencent(days=reconcile_days)
                        ref_after = storage.reference_exchange_counts()
                        still_missing = [
                            d for d in closed[-min(5, settings.full_minute_retention_days or 5) :]
                            if not is_day_partition_healthy(d, ref_counts=ref_after, reg_counts=reg_counts)
                        ]
                        if (not res.get("written")) or still_missing:
                            self._reconcile_fail_streak += 1
                        else:
                            self._reconcile_fail_streak = 0
                    elif not missing:
                        self._reconcile_fail_streak = 0
            except Exception as exc:  # noqa: BLE001
                self._reconcile_fail_streak += 1
                self._last_reconcile_attempt_ts = time.time()
                logger.warning("后台聚合循环异常 (streak=%d): %s", self._reconcile_fail_streak, exc)
            await asyncio.sleep(20)

    def start(self) -> None:
        if self._running:
            return
        self._running = True
        self._task = asyncio.create_task(self._loop())

    async def stop(self) -> None:
        self._running = False
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        await http_sources.close()


aggregator = IntradayAggregator()
