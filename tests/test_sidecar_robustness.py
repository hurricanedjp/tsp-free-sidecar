"""free-data-sidecar 持久化离线回归测试套件（零外网依赖，覆盖全部已知边界与风控契约）。"""
from __future__ import annotations

import asyncio
import logging
import tempfile
import time
import unittest
from datetime import datetime
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch
from zoneinfo import ZoneInfo

from app import router_service
from app.aggregator import IntradayAggregator, check_day_1m_completeness, finalizable_trading_days
from app.providers.http_sources import _parse_qq_quote_line, _parse_qq_timestamp, http_sources
from app.storage import ParquetStorage
from app.symbols import normalize_symbol
from scripts import backfill_history

_BJ = ZoneInfo("Asia/Shanghai")


def _make_sample_bars(day_s: str, symbols: list[str]) -> list[dict]:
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


class SidecarSyncRobustnessTests(unittest.TestCase):
    """纯同步边界与数据结构回归测试。"""

    def test_01_normalize_symbol_beijing_92_and_b_shares(self) -> None:
        self.assertEqual(normalize_symbol("920001"), "920001.BJ")
        self.assertEqual(normalize_symbol("430047"), "430047.BJ")
        self.assertEqual(normalize_symbol("830799"), "830799.BJ")
        self.assertEqual(normalize_symbol("600519"), "600519.SH")
        self.assertEqual(normalize_symbol("510300"), "510300.SH")
        self.assertEqual(normalize_symbol("900901"), "900901.SH")
        self.assertEqual(normalize_symbol("000001"), "000001.SZ")

    def test_02_depth5_preserves_zero_price_and_int_volume(self) -> None:
        parts = [""] * 40
        parts[1] = "平安银行"
        parts[2] = "000001"
        parts[3] = "12.10"
        parts[4] = "11.00"
        parts[5] = "12.10"
        parts[6] = "100000"
        parts[9], parts[10] = "12.10", "54321"
        parts[11], parts[12] = "12.09", "1000"
        # 涨停封板时卖一价位为 0.00 / 量 0（合法零值必须保留）
        parts[19], parts[20] = "0.00", "0"
        # 缺失档位保持空串 ""，不得补 0
        parts[30] = "20261211150000"
        parts[33], parts[34], parts[35] = "12.10", "12.00", "12.10/100000/121000000"
        rec = _parse_qq_quote_line("sz000001", "~".join(parts), {"sz000001": "000001.SZ"})
        self.assertIsNotNone(rec)
        assert rec is not None
        self.assertEqual(rec["bids"], [[12.10, 54321], [12.09, 1000]])
        self.assertIsInstance(rec["bids"][0][1], int)
        self.assertEqual(rec["asks"], [[0.0, 0]])
        self.assertIsInstance(rec["asks"][0][1], int)
        self.assertIsNotNone(rec["timestamp"])

    def test_03_parse_qq_timestamp_uses_beijing_tz(self) -> None:
        ts_ms = _parse_qq_timestamp("20261211150000")
        expected = int(datetime(2026, 12, 11, 15, 0, 0, tzinfo=_BJ).timestamp() * 1000)
        self.assertEqual(ts_ms, expected)

    def test_04_quote_cache_invalidates_across_150005_cutoff_and_day(self) -> None:
        t_pre = datetime(2026, 12, 11, 14, 59, 40, tzinfo=_BJ).timestamp()
        now_post = datetime(2026, 12, 11, 15, 0, 10)
        with patch("app.router_service.time.time", return_value=now_post.replace(tzinfo=_BJ).timestamp()):
            self.assertFalse(router_service._is_quote_cache_valid(t_pre, now_post, 60.0))
            t_after = datetime(2026, 12, 11, 15, 0, 6, tzinfo=_BJ).timestamp()
            self.assertTrue(router_service._is_quote_cache_valid(t_after, now_post, 60.0))
            t_yday = datetime(2026, 12, 10, 15, 0, 6, tzinfo=_BJ).timestamp()
            self.assertFalse(router_service._is_quote_cache_valid(t_yday, now_post, 999999.0))

    def test_05_finalizable_trading_days_blocks_intraday_today(self) -> None:
        days = ["2026-12-10", "2026-12-11"]
        self.assertEqual(finalizable_trading_days(days, datetime(2026, 12, 11, 11, 30)), ["2026-12-10"])
        self.assertEqual(finalizable_trading_days(days, datetime(2026, 12, 11, 15, 5)), ["2026-12-10"])
        self.assertEqual(finalizable_trading_days(days, datetime(2026, 12, 11, 15, 6)), ["2026-12-10", "2026-12-11"])
        self.assertEqual(finalizable_trading_days(days, datetime(2026, 12, 13, 10, 0)), ["2026-12-10", "2026-12-11"])

    def test_06_ingest_quotes_cold_start_and_resume_prevent_volume_spike(self) -> None:
        agg = IntradayAggregator()
        t_1030 = datetime(2026, 12, 11, 10, 30, 0)
        t_1030_ms = int(t_1030.replace(tzinfo=_BJ).timestamp() * 1000)
        with patch("app.aggregator._bj_now", return_value=t_1030), patch("app.aggregator.time.time", return_value=t_1030_ms / 1000.0):
            agg.ingest_quotes([{"symbol": "000001.SZ", "last_price": 12.1, "volume": 500000.0, "amount": 6e8, "timestamp": t_1030_ms}])
            self.assertEqual(agg._bars, {})
            self.assertEqual(agg._slots_seen, set())

        t_1030_10 = datetime(2026, 12, 11, 10, 30, 10)
        t_1030_10_ms = int(t_1030_10.replace(tzinfo=_BJ).timestamp() * 1000)
        with patch("app.aggregator._bj_now", return_value=t_1030_10), patch("app.aggregator.time.time", return_value=t_1030_10_ms / 1000.0):
            agg.ingest_quotes([{"symbol": "000001.SZ", "last_price": 12.12, "volume": 500120.0, "amount": 600145440.0, "timestamp": t_1030_10_ms}])
            bars = agg.get_day_bars("2026-12-11", ["000001.SZ"])
            self.assertEqual(len(bars), 1)
            self.assertEqual(bars[0]["volume"], 120.0)

        # 模拟盘中休眠 120 秒恢复，跳过增量尖峰，再过 10 秒正常累计
        t_1032_10 = datetime(2026, 12, 11, 10, 32, 10)
        t_1032_10_ms = int(t_1032_10.replace(tzinfo=_BJ).timestamp() * 1000)
        with patch("app.aggregator._bj_now", return_value=t_1032_10), patch("app.aggregator.time.time", return_value=t_1032_10_ms / 1000.0):
            agg.ingest_quotes([{"symbol": "000001.SZ", "last_price": 12.20, "volume": 800000.0, "amount": 9.6e8, "timestamp": t_1032_10_ms}])
            self.assertEqual(len(agg.get_day_bars("2026-12-11", ["000001.SZ"])), 1)

        t_1032_20 = datetime(2026, 12, 11, 10, 32, 20)
        t_1032_20_ms = int(t_1032_20.replace(tzinfo=_BJ).timestamp() * 1000)
        with patch("app.aggregator._bj_now", return_value=t_1032_20), patch("app.aggregator.time.time", return_value=t_1032_20_ms / 1000.0):
            agg.ingest_quotes([{"symbol": "000001.SZ", "last_price": 12.21, "volume": 800050.0, "amount": 960061050.0, "timestamp": t_1032_20_ms}])
            bars = agg.get_day_bars("2026-12-11", ["000001.SZ"])
            self.assertEqual(len(bars), 2)
            self.assertEqual(bars[-1]["volume"], 50.0)

    def test_07_ingest_quotes_off_hours_does_not_clear_existing_bars(self) -> None:
        agg = IntradayAggregator()
        agg._day = "2026-12-11"
        agg._bars = {"000001.SZ": {"2026-12-11 09:31:00": {"symbol": "000001.SZ", "datetime": "2026-12-11 09:31:00"}}}
        t_sun = datetime(2026, 12, 13, 10, 50, 0)
        t_sun_ms = int(t_sun.replace(tzinfo=_BJ).timestamp() * 1000)
        with patch("app.aggregator._bj_now", return_value=t_sun), patch("app.aggregator.time.time", return_value=t_sun_ms / 1000.0):
            agg.ingest_quotes([{"symbol": "000001.SZ", "last_price": 12.0, "volume": 100.0, "amount": 1200.0, "timestamp": t_sun_ms}])
        self.assertEqual(agg._day, "2026-12-11")
        self.assertIn("000001.SZ", agg._bars)

    def test_10_polars_df_cache_hit_invalidation_and_ttl_eviction(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            st = ParquetStorage(Path(tmp))
            bars = _make_sample_bars("2026-12-11", ["000001.SZ", "600519.SH"])
            st.write_day_1m("2026-12-11", bars, finalize=True, auto_prune=False)
            self.assertNotIn("2026-12-11", st._df_cache)

            got = st.read_day_1m("2026-12-11", symbols=["000001.SZ"], start_s="2026-12-11 09:31:00", end_s="2026-12-11 10:00:00")
            self.assertEqual(len(got), 1)
            self.assertIn("2026-12-11", st._df_cache)

            # 覆盖写盘应立即失效旧缓存
            st.write_day_1m("2026-12-11", bars, finalize=True, auto_prune=False)
            self.assertNotIn("2026-12-11", st._df_cache)

            # 读取 3 天应按 _DF_CACHE_MAX_DAYS=2 淘汰最旧一天
            for d in ("2026-12-09", "2026-12-10", "2026-12-11"):
                st.write_day_1m(d, _make_sample_bars(d, ["000001.SZ"]), finalize=True, auto_prune=False)
                st.read_day_1m(d, ["000001.SZ"])
            self.assertLessEqual(len(st._df_cache), 2)

            # TTL 超过 120s 后应自动淘汰清空
            now_t = time.time()
            with patch("app.storage.time.time", return_value=now_t + 130.0):
                removed = st.evict_expired_df_cache()
            self.assertGreaterEqual(removed, 1)
            self.assertEqual(len(st._df_cache), 0)

    def test_15_neg_cache_is_bounded(self) -> None:
        backup = dict(router_service._EMPTY_CACHE)
        try:
            router_service._EMPTY_CACHE.clear()
            for i in range(router_service._EMPTY_CACHE_MAX_SIZE + 100):
                router_service._mark_neg_cached(f"{i:06d}.SZ", "1m")
            self.assertLessEqual(len(router_service._EMPTY_CACHE), router_service._EMPTY_CACHE_MAX_SIZE)
        finally:
            router_service._EMPTY_CACHE.clear()
            router_service._EMPTY_CACHE.update(backup)

    def test_16_httpx_logger_defaults_to_warning(self) -> None:
        import app.main  # noqa: F401
        self.assertEqual(logging.getLogger("httpx").level, logging.WARNING)
        self.assertEqual(logging.getLogger("httpcore").level, logging.WARNING)

    def test_17_corrupt_finalized_days_json_not_overwritten(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            st = ParquetStorage(Path(tmp))
            st.write_day_1m("2026-12-10", _make_sample_bars("2026-12-10", ["000001.SZ"]), finalize=True, auto_prune=False)
            self.assertTrue(st.is_day_finalized("2026-12-10"))

            # 破坏 finalized_days.json（mtime 变化会触发 cache 失效并重读）
            time.sleep(0.01)
            st._finalized_path.write_text("{ broken json", encoding="utf-8")

            # 只读接口不崩溃且保留 .corrupt.* 备份
            self.assertFalse(st.is_day_finalized("2026-12-10"))
            backups = list(st._meta_dir.glob("finalized_days.json.corrupt.*"))
            self.assertEqual(len(backups), 1)

            # 写入封账路径必须抛出异常拒绝覆写原损坏文件
            with self.assertRaises(RuntimeError):
                st.write_day_1m("2026-12-11", _make_sample_bars("2026-12-11", ["000001.SZ"]), finalize=True, auto_prune=False)
            self.assertEqual(st._finalized_path.read_text(encoding="utf-8"), "{ broken json")

    def test_18_completeness_gate_rejects_half_day_and_clock_jump(self) -> None:
        # 1) 4000 只 × 200 根（800,000 行）即使达旧行数门槛，每股不足 235 根必须被拒
        half_bars = [
            {"symbol": f"{i:06d}.SZ", "datetime": "2026-12-11 15:00:00" if m == 199 else "2026-12-11 10:00:00"}
            for i in range(4000)
            for m in range(200)
        ]
        ok_half, meta_half = check_day_1m_completeness("2026-12-11", half_bars)
        self.assertFalse(ok_half)
        self.assertEqual(meta_half["full_symbols"], 0)

        # 2) 时钟跳变误闯盘后，但 max_dt=14:59:00 < 15:00:00 必须被拒
        pre_close_bars = [
            {"symbol": f"{i:06d}.SZ", "datetime": "2026-12-11 14:59:00"}
            for i in range(4000)
            for _ in range(240)
        ]
        ok_pre, meta_pre = check_day_1m_completeness("2026-12-11", pre_close_bars)
        self.assertFalse(ok_pre)
        self.assertFalse(meta_pre["has_close_bar"])

        # 3) 三市分布 1800 SH + 2000 SZ + 200 BJ = 4000 只 × 240 根且含 15:00:00 收盘 bar 才允许封账
        tri_syms = (
            [f"60{i:04d}.SH" for i in range(1800)]
            + [f"{i:06d}.SZ" for i in range(2000)]
            + [f"92{i:04d}.BJ" for i in range(200)]
        )
        full_bars = [
            {"symbol": sym, "datetime": "2026-12-11 15:00:00" if m == 239 else "2026-12-11 09:31:00"}
            for sym in tri_syms
            for m in range(240)
        ]
        ok_full, meta_full = check_day_1m_completeness("2026-12-11", full_bars)
        self.assertTrue(ok_full)
        self.assertEqual(meta_full["full_symbols"], 4000)
        self.assertEqual(meta_full["exchanges"], {"SH": 1800, "SZ": 2000, "BJ": 200})

        # 3b) 4000 只纯 SZ（缺 SH 与 BJ）即使满 240 根 + 15:00 收盘 bar 也必须被拒
        sz_only_bars = [
            {"symbol": f"{i:06d}.SZ", "datetime": "2026-12-11 15:00:00" if m == 239 else "2026-12-11 09:31:00"}
            for i in range(4000)
            for m in range(240)
        ]
        ok_sz_only, meta_sz_only = check_day_1m_completeness("2026-12-11", sz_only_bars)
        self.assertFalse(ok_sz_only)
        self.assertEqual(meta_sz_only["exchanges"], {"SH": 0, "SZ": 4000, "BJ": 0})

        # 4) 仅 1 只标的凑满 240 slot 不应判定为全市场内存覆盖
        agg = IntradayAggregator()
        agg._day = "2026-12-11"
        agg._slots_seen = {f"slot-{i}" for i in range(240)}
        agg._bars = {"000001.SZ": {"2026-12-11 09:31:00": {}}}
        self.assertFalse(agg.has_memory_coverage("2026-12-11"))

    def test_19_quote_cache_invalidates_at_150000_and_150005(self) -> None:
        t_145958 = datetime(2026, 12, 11, 14, 59, 58, tzinfo=_BJ).timestamp()
        t_150002 = datetime(2026, 12, 11, 15, 0, 2, tzinfo=_BJ).timestamp()
        t_150006 = datetime(2026, 12, 11, 15, 0, 6, tzinfo=_BJ).timestamp()

        now_150002 = datetime(2026, 12, 11, 15, 0, 2)
        with patch("app.router_service.time.time", return_value=t_150002):
            self.assertFalse(router_service._is_quote_cache_valid(t_145958, now_150002, 60.0))

        now_150006 = datetime(2026, 12, 11, 15, 0, 6)
        with patch("app.router_service.time.time", return_value=t_150006):
            self.assertFalse(router_service._is_quote_cache_valid(t_150002, now_150006, 60.0))

        now_150010 = datetime(2026, 12, 11, 15, 0, 10)
        with patch("app.router_service.time.time", return_value=now_150010.replace(tzinfo=_BJ).timestamp()):
            self.assertTrue(router_service._is_quote_cache_valid(t_150006, now_150010, 60.0))

    def test_21_neg_cache_isolates_across_calendar_days(self) -> None:
        backup = dict(router_service._EMPTY_CACHE)
        try:
            router_service._EMPTY_CACHE.clear()
            router_service._mark_neg_cached("000001.SZ", "1m", day_str="2026-12-11")
            self.assertTrue(router_service._is_neg_cached("000001.SZ", "1m", day_str="2026-12-11"))
            self.assertFalse(router_service._is_neg_cached("000001.SZ", "1m", day_str="2026-12-12"))
        finally:
            router_service._EMPTY_CACHE.clear()
            router_service._EMPTY_CACHE.update(backup)


class SidecarAsyncRobustnessTests(unittest.IsolatedAsyncioTestCase):
    """异步路由与校准逻辑回归测试（全 Mock 零外网）。"""

    async def test_08_reconcile_rejects_incomplete_day_finalization(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            st = ParquetStorage(Path(tmp))
            agg = IntradayAggregator()
            partial_bars = _make_sample_bars("2026-12-11", ["000001.SZ", "600519.SH"])
            with (
                patch("app.aggregator.storage", st),
                patch("app.aggregator.registry.all_symbols", return_value=["000001.SZ", "600519.SH"]),
                patch("app.aggregator.http_sources.fetch_qq_5d_1m_result", new=AsyncMock(return_value=(partial_bars, True))),
                patch("app.aggregator._bj_now", return_value=datetime(2026, 12, 13, 11, 0)),
            ):
                res = await agg.reconcile_with_tencent(days=5, auto_prune=False)
            self.assertEqual(res["written"], {})
            self.assertIn("2026-12-11", res["skipped"])
            self.assertFalse(st.is_day_finalized("2026-12-11"))

    async def test_09_reconcile_finalizes_complete_day_and_releases_bars_off_hours(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            st = ParquetStorage(Path(tmp))
            agg = IntradayAggregator()
            agg._bars = {"000001.SZ": {"2026-12-11 09:31:00": {"symbol": "000001.SZ"}}}
            syms = ["000001.SZ", "600519.SH"]
            with (
                patch("app.aggregator.storage", st),
                patch("app.aggregator._MIN_FINALIZE_SYMBOLS", 2),
                patch("app.aggregator._MIN_FINALIZE_ROWS", 4),
                patch("app.aggregator._MIN_BARS_PER_FULL_SYMBOL", 2),
                patch("app.aggregator._MIN_FINALIZE_SH", 1),
                patch("app.aggregator._MIN_FINALIZE_SZ", 1),
                patch("app.aggregator._MIN_FINALIZE_BJ", 0),
                patch("app.aggregator.registry.all_symbols", return_value=syms),
                patch(
                    "app.aggregator.http_sources.fetch_qq_5d_1m_result",
                    new=AsyncMock(side_effect=lambda s: (_make_sample_bars("2026-12-11", [s]), True)),
                ),
                patch("app.aggregator._bj_now", return_value=datetime(2026, 12, 13, 11, 0)),
            ):
                res = await agg.reconcile_with_tencent(days=5, auto_prune=False)
            self.assertEqual(res["written"].get("2026-12-11"), 4)
            self.assertTrue(st.is_day_finalized("2026-12-11"))
            self.assertEqual(agg._bars, {})
            self.assertEqual(agg._day, "")

    async def test_11_fastpath_skips_holidays_with_zero_network(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            st = ParquetStorage(Path(tmp))
            st.write_day_1m("2026-09-30", _make_sample_bars("2026-09-30", ["000001.SZ"]), finalize=True, auto_prune=False)
            st.write_day_1m("2026-10-09", _make_sample_bars("2026-10-09", ["000001.SZ"]), finalize=True, auto_prune=False)
            with (
                patch("app.router_service.storage", st),
                patch("app.router_service.aggregator.has_memory_coverage", return_value=False),
                patch("app.aggregator._MIN_FINALIZE_SYMBOLS", 1),
                patch("app.aggregator._MIN_FINALIZE_SH", 0),
                patch("app.aggregator._MIN_FINALIZE_SZ", 1),
                patch("app.aggregator._MIN_FINALIZE_BJ", 0),
                patch("app.aggregator.registry.all_symbols", return_value=[]),
                patch.object(http_sources, "fetch_recent_trading_days", new=AsyncMock(return_value=["2026-09-30", "2026-10-09"])),
            ):
                rows = await router_service._try_local_1m_fastpath(
                    ["000001.SZ"],
                    "2026-09-30 15:00:00",
                    "2026-10-09 15:00:00",
                    "2026-10-09",
                    datetime(2026, 10, 9, 16, 0),
                    is_bulk=True,
                )
            self.assertIsNotNone(rows)
            assert rows is not None
            self.assertEqual([r["datetime"] for r in rows], ["2026-09-30 15:00:00", "2026-10-09 09:31:00", "2026-10-09 15:00:00"])

    async def test_12_fastpath_over_5_days_offline_serves_local_5_days(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            st = ParquetStorage(Path(tmp))
            recent = ["2026-12-07", "2026-12-08", "2026-12-09", "2026-12-10", "2026-12-11"]
            for d in recent:
                st.write_day_1m(d, _make_sample_bars(d, ["000001.SZ"]), finalize=True, auto_prune=False)
            with (
                patch("app.router_service.storage", st),
                patch("app.router_service.aggregator.has_memory_coverage", return_value=False),
                patch("app.aggregator._MIN_FINALIZE_SYMBOLS", 1),
                patch("app.aggregator._MIN_FINALIZE_SH", 0),
                patch("app.aggregator._MIN_FINALIZE_SZ", 1),
                patch("app.aggregator._MIN_FINALIZE_BJ", 0),
                patch("app.aggregator.registry.all_symbols", return_value=[]),
                patch.object(http_sources, "fetch_recent_trading_days", new=AsyncMock(return_value=recent)),
            ):
                rows = await router_service._try_local_1m_fastpath(
                    ["000001.SZ"],
                    "2026-11-25 15:00:00",
                    "2026-12-13 11:00:00",
                    "2026-12-13",
                    datetime(2026, 12, 13, 11, 0),
                    is_bulk=True,
                )
            self.assertIsNotNone(rows)
            assert rows is not None
            self.assertEqual(len(rows), 10)

    async def test_13_handle_daily_weekend_blank_day_and_partial_snapshot_guard(self) -> None:
        now_sun = datetime(2026, 12, 13, 11, 0)
        full_quotes = [
            {
                "symbol": f"{i:06d}.SZ",
                "trade_date": "2026-12-11",
                "open": 10.0,
                "high": 10.5,
                "low": 9.8,
                "last_price": 10.2,
                "volume": 1000.0,
                "amount": 1020000.0,
                "timestamp": 1796972400000,
            }
            for i in range(1, 3005)
        ]
        now_ts = now_sun.replace(tzinfo=_BJ).timestamp()
        with (
            patch("app.router_service.datetime") as mock_dt,
            patch.object(http_sources, "fetch_recent_trading_days", new=AsyncMock(return_value=["2026-12-10", "2026-12-11"])),
        ):
            mock_dt.now.return_value = now_sun.replace(tzinfo=_BJ)
            mock_dt.strptime = datetime.strptime
            mock_dt.fromtimestamp = datetime.fromtimestamp
            # 1) 周日只请求 12-13 -> 直接短路返回 []
            empty_rows = await router_service.handle_daily({
                "symbols": ["000001.SZ"],
                "start_time": "2026-12-13",
                "end_time": "2026-12-13",
            })
            self.assertEqual(empty_rows, [])

            # 2) 周日请求 [12-11 ~ 12-13] 且快照达标 (>=3000) -> 命中快照通道
            with (
                patch("app.router_service.aggregator.get_cached_quotes_with_ts", return_value=(full_quotes, now_ts - 5)),
                patch("app.router_service.time.time", return_value=now_ts),
            ):
                snap_rows = await router_service.handle_daily({
                    "symbols": ["000001.SZ"],
                    "start_time": "2026-12-11",
                    "end_time": "2026-12-13",
                })
            self.assertEqual(len(snap_rows), 1)
            self.assertEqual(snap_rows[0]["date"], "2026-12-11")

            # 3) 残缺快照 (<3000) 应被拒绝并走单股查询，不再丢股
            with (
                patch("app.router_service.aggregator.get_cached_quotes_with_ts", return_value=(full_quotes[:200], now_ts - 5)),
                patch("app.router_service.aggregator.refresh_full_quotes_once", new=AsyncMock(return_value=full_quotes[:200])),
                patch("app.router_service.time.time", return_value=now_ts),
                patch.object(
                    http_sources,
                    "fetch_qq_daily_result",
                    new=AsyncMock(return_value=([{"symbol": "000001.SZ", "date": "2026-12-11", "open": 10.0, "high": 10.5, "low": 9.8, "close": 10.2, "volume": 1000.0, "amount": 1020000.0}], True)),
                ) as mock_hist,
            ):
                fallback_rows = await router_service.handle_daily({
                    "symbols": ["000001.SZ"],
                    "start_time": "2026-12-11",
                    "end_time": "2026-12-13",
                })
            mock_hist.assert_awaited_once()
            self.assertEqual(len(fallback_rows), 1)

    async def test_14_handle_daily_network_failure_does_not_poison_neg_cache(self) -> None:
        backup = dict(router_service._EMPTY_CACHE)
        try:
            router_service._EMPTY_CACHE.clear()
            now_sun = datetime(2026, 12, 13, 11, 0)
            syms = [f"00000{i}.SZ" for i in range(1, 8)]  # >5 批量跳过 Baostock
            with (
                patch("app.router_service.datetime") as mock_dt,
                patch.object(http_sources, "fetch_recent_trading_days", new=AsyncMock(return_value=["2026-12-10", "2026-12-11"])),
                patch.object(http_sources, "fetch_qq_daily_result", new=AsyncMock(return_value=([], False))),
            ):
                mock_dt.now.return_value = now_sun.replace(tzinfo=_BJ)
                mock_dt.strptime = datetime.strptime
                mock_dt.fromtimestamp = datetime.fromtimestamp
                rows = await router_service.handle_daily({
                    "symbols": syms,
                    "start_time": "2026-12-08",
                    "end_time": "2026-12-09",
                })
            self.assertEqual(rows, [])
            self.assertEqual(len(router_service._EMPTY_CACHE), 0)

            # 若上游明确 200 返回空 (ok=True)，才写入负缓存
            with (
                patch("app.router_service.datetime") as mock_dt,
                patch.object(http_sources, "fetch_recent_trading_days", new=AsyncMock(return_value=["2026-12-10", "2026-12-11"])),
                patch.object(http_sources, "fetch_qq_daily_result", new=AsyncMock(return_value=([], True))),
            ):
                mock_dt.now.return_value = now_sun.replace(tzinfo=_BJ)
                mock_dt.strptime = datetime.strptime
                mock_dt.fromtimestamp = datetime.fromtimestamp
                await router_service.handle_daily({
                    "symbols": syms,
                    "start_time": "2026-12-08",
                    "end_time": "2026-12-09",
                })
            self.assertEqual(len(router_service._EMPTY_CACHE), len(syms))
        finally:
            router_service._EMPTY_CACHE.clear()
            router_service._EMPTY_CACHE.update(backup)

    async def test_20_fetch_qq_daily_result_partial_segment_failure_returns_not_ok(self) -> None:
        resp_ok = MagicMock()
        resp_ok.raise_for_status = MagicMock()
        resp_ok.json.return_value = {
            "data": {"sz000001": {"day": [["2024-01-02", "10.0", "10.2", "10.3", "9.9", "1000", "0", "0", "102"]]}}
        }
        calls = 0

        async def _fake_get(*_args, **_kwargs):
            nonlocal calls
            calls += 1
            if calls == 1:
                return resp_ok
            raise RuntimeError("segment 2 timeout")

        with (
            patch.object(http_sources._client, "get", side_effect=_fake_get),
            patch("app.providers.http_sources.asyncio.sleep", new=AsyncMock()),
        ):
            rows, ok = await http_sources.fetch_qq_daily_result("000001.SZ", "2024-01-01", "2025-12-31")
        self.assertEqual(len(rows), 1)
        self.assertFalse(ok)

    async def test_22_backfill_1m_respects_limit_and_completeness_gate(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            st = ParquetStorage(Path(tmp))
            bars = _make_sample_bars("2026-12-11", ["000001.SZ"])
            with (
                patch.object(backfill_history, "storage", st),
                patch("app.aggregator.storage", st),
                patch.object(backfill_history.registry, "all_symbols", return_value=["000001.SZ", "600519.SH"]),
                patch("app.aggregator.registry.all_symbols", return_value=["000001.SZ", "600519.SH"]),
                patch.object(backfill_history.http_sources, "fetch_qq_5d_1m", new=AsyncMock(return_value=bars)),
                patch.object(backfill_history.http_sources, "fetch_qq_5d_1m_result", new=AsyncMock(return_value=(bars, True))),
                patch.object(backfill_history.http_sources, "close", new=AsyncMock()),
                patch.object(backfill_history, "_bj_now", return_value=datetime(2026, 12, 13, 11, 0)),
                patch("app.aggregator._bj_now", return_value=datetime(2026, 12, 13, 11, 0)),
            ):
                await backfill_history.run_backfill("1m", 5, 2, True, True, limit=1)
                self.assertFalse(st.is_day_finalized("2026-12-11"))
                self.assertFalse((st._daily_dir / "2026-12-11.parquet").exists())
                self.assertTrue((st._daily_dir / "2026-12-11.tmp.limit_test.part").exists())
                # 即便 limit=0，未达到全市场完整度门槛也绝不允许封账
                await backfill_history.run_backfill("1m", 5, 2, True, True, limit=0)
                self.assertFalse(st.is_day_finalized("2026-12-11"))

    async def test_23_daily_quote_lock_releases_on_task_cancel(self) -> None:
        now_sun = datetime(2026, 12, 13, 11, 0)
        now_ts = now_sun.replace(tzinfo=_BJ).timestamp()
        full_quotes = [
            {
                "symbol": f"{i:06d}.SZ",
                "trade_date": "2026-12-11",
                "open": 10.0,
                "high": 10.5,
                "low": 9.8,
                "last_price": 10.2,
                "volume": 1000.0,
                "amount": 1020000.0,
                "timestamp": int(now_ts * 1000),
            }
            for i in range(1, 3005)
        ]
        entered = asyncio.Event()
        gate = asyncio.Event()
        call_count = 0

        async def _fake_refresh():
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                entered.set()
                await gate.wait()
            return full_quotes

        with (
            patch("app.router_service.datetime") as mock_dt,
            patch.object(http_sources, "fetch_recent_trading_days", new=AsyncMock(return_value=["2026-12-10", "2026-12-11"])),
            patch("app.router_service.aggregator.get_cached_quotes_with_ts", return_value=(None, 0.0)),
            patch("app.router_service.aggregator.refresh_full_quotes_once", side_effect=_fake_refresh),
            patch("app.router_service.time.time", return_value=now_ts),
        ):
            mock_dt.now.return_value = now_sun.replace(tzinfo=_BJ)
            mock_dt.strptime = datetime.strptime
            mock_dt.fromtimestamp = datetime.fromtimestamp

            t1 = asyncio.create_task(router_service.handle_daily({
                "symbols": ["000001.SZ"],
                "start_time": "2026-12-11",
                "end_time": "2026-12-13",
            }))
            await entered.wait()
            t1.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await t1

            self.assertFalse(router_service._DAILY_QUOTE_LOCK.locked())
            rows = await asyncio.wait_for(
                router_service.handle_daily({
                    "symbols": ["000001.SZ"],
                    "start_time": "2026-12-11",
                    "end_time": "2026-12-13",
                }),
                timeout=2.0,
            )
            self.assertEqual(len(rows), 1)

    async def test_24_lunch_break_does_not_clear_morning_bars(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            st = ParquetStorage(Path(tmp))
            agg = IntradayAggregator()
            agg._day = "2026-12-15"
            agg._bars = {"000001.SZ": {"2026-12-15 09:31:00": {"symbol": "000001.SZ", "datetime": "2026-12-15 09:31:00"}}}
            agg._slots_seen = {"2026-12-15 09:31:00"}

            with patch("app.aggregator.storage", st):
                # 11:35 午休与 15:04 收盘缓冲期间绝不释放当日上午内存
                self.assertFalse(agg.should_release_memory(datetime(2026, 12, 15, 11, 35)))
                self.assertFalse(agg.should_release_memory(datetime(2026, 12, 15, 15, 4)))

                # 12:00 午休执行历史日校准，也不清空当日 _bars
                with (
                    patch("app.aggregator._MIN_FINALIZE_SYMBOLS", 2),
                    patch("app.aggregator._MIN_FINALIZE_ROWS", 4),
                    patch("app.aggregator._MIN_BARS_PER_FULL_SYMBOL", 2),
                    patch("app.aggregator._MIN_FINALIZE_SH", 1),
                    patch("app.aggregator._MIN_FINALIZE_SZ", 1),
                    patch("app.aggregator._MIN_FINALIZE_BJ", 0),
                    patch("app.aggregator.registry.all_symbols", return_value=["000001.SZ", "600519.SH"]),
                    patch(
                        "app.aggregator.http_sources.fetch_qq_5d_1m_result",
                        new=AsyncMock(side_effect=lambda s: (_make_sample_bars("2026-12-14", [s]), True)),
                    ),
                    patch("app.aggregator._bj_now", return_value=datetime(2026, 12, 15, 12, 0)),
                ):
                    res = await agg.reconcile_with_tencent(days=5, auto_prune=False)
                self.assertEqual(res["written"].get("2026-12-14"), 4)
                self.assertEqual(agg._day, "2026-12-15")
                self.assertIn("000001.SZ", agg._bars)

                # 15:07 当日尚未封账时不盲目释放；一旦封账（或 16:00 后 / 跨日）则立即释放
                self.assertFalse(agg.should_release_memory(datetime(2026, 12, 15, 15, 7)))
                st.write_day_1m("2026-12-15", _make_sample_bars("2026-12-15", ["000001.SZ"]), finalize=True, auto_prune=False)
                self.assertTrue(agg.should_release_memory(datetime(2026, 12, 15, 15, 7)))
                self.assertTrue(agg._release_memory_if_safe(datetime(2026, 12, 15, 15, 7)))
                self.assertEqual(agg._bars, {})

    async def test_25_has_intraday_coverage_detects_missing_morning_and_midday_gaps(self) -> None:
        agg = IntradayAggregator()
        agg._day = "2026-12-15"
        agg._bars = {f"{i:06d}.SZ": {} for i in range(4000)}

        morning_slots = [f"2026-12-15 {9 + (31 + m) // 60:02d}:{(31 + m) % 60:02d}:00" for m in range(120)]
        afternoon_35 = [f"2026-12-15 13:{1 + m:02d}:00" for m in range(35)]

        # 1) 完整早盘 + 下午 35 根，在 13:35 时应判定为连续覆盖
        agg._slots_seen = set(morning_slots + afternoon_35)
        self.assertTrue(agg.has_intraday_coverage("2026-12-15", datetime(2026, 12, 15, 13, 35)))

        # 2) 上午满槽在 12:15 午休有效，但到了 13:15 下午未新采帧则判 False
        agg._slots_seen = set(morning_slots)
        self.assertTrue(agg.has_intraday_coverage("2026-12-15", datetime(2026, 12, 15, 12, 15)))
        self.assertFalse(agg.has_intraday_coverage("2026-12-15", datetime(2026, 12, 15, 13, 15)))

        # 3) 仅下午段（缺失上午）必须判 False
        agg._slots_seen = set(afternoon_35)
        self.assertFalse(agg.has_intraday_coverage("2026-12-15", datetime(2026, 12, 15, 13, 35)))

        # 4) 盘中休眠缺 30 分钟（缺口 > 3 根）必须判 False
        agg._slots_seen = set(morning_slots[:90] + afternoon_35)
        self.assertFalse(agg.has_intraday_coverage("2026-12-15", datetime(2026, 12, 15, 13, 35)))

    async def test_26_single_stock_intraday_falls_back_to_tencent_when_memory_incomplete(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            st = ParquetStorage(Path(tmp))
            now_pm = datetime(2026, 12, 15, 13, 36)
            mem_only_pm = [
                {"symbol": "600467.SH", "datetime": "2026-12-15 13:01:00", "open": 9.9, "high": 9.9, "low": 9.9, "close": 9.9, "volume": 1.0, "amount": 99.0},
                {"symbol": "600467.SH", "datetime": "2026-12-15 13:36:00", "open": 3.51, "high": 3.52, "low": 3.50, "close": 3.52, "volume": 120.0, "amount": 42240.0},
            ]
            qq_full_day = [
                {"symbol": "600467.SH", "datetime": "2026-12-15 09:31:00", "open": 3.94, "high": 3.94, "low": 3.72, "close": 3.72, "volume": 304702.0, "amount": 116322500.0},
                {"symbol": "600467.SH", "datetime": "2026-12-15 13:01:00", "open": 3.50, "high": 3.50, "low": 3.49, "close": 3.49, "volume": 43089.0, "amount": 15053986.0},
                {"symbol": "600467.SH", "datetime": "2026-12-15 13:35:00", "open": 3.49, "high": 3.50, "low": 3.49, "close": 3.50, "volume": 400.0, "amount": 140000.0},
            ]
            with (
                patch("app.router_service.storage", st),
                patch("app.router_service.datetime") as mock_dt,
                patch("app.router_service.aggregator.has_intraday_coverage", return_value=False),
                patch("app.router_service.aggregator.has_memory_coverage", return_value=False),
                patch("app.router_service.aggregator.get_today_bars", return_value=mem_only_pm),
                patch.object(http_sources, "fetch_recent_trading_days", new=AsyncMock(return_value=["2026-12-14", "2026-12-15"])),
                patch.object(http_sources, "fetch_qq_intraday_1m", new=AsyncMock(return_value=qq_full_day)) as mock_qq,
            ):
                mock_dt.now.return_value = now_pm.replace(tzinfo=_BJ)
                mock_dt.strptime = datetime.strptime
                mock_dt.fromtimestamp = datetime.fromtimestamp
                rows = await router_service.handle_minute({
                    "symbols": ["600467.SH"],
                    "freq": "1m",
                    "start_time": "2026-12-15 00:00:00",
                    "end_time": "2026-12-15 15:00:00",
                })
            mock_qq.assert_awaited_once_with("600467.SH")
            self.assertEqual([r["datetime"] for r in rows], [
                "2026-12-15 09:31:00",
                "2026-12-15 13:01:00",
                "2026-12-15 13:35:00",
                "2026-12-15 13:36:00",
            ])
            # 13:01 保留腾讯精确 bar，不被内存中残缺快照覆盖
            bar_1301 = next(r for r in rows if r["datetime"] == "2026-12-15 13:01:00")
            self.assertEqual(bar_1301["close"], 3.49)
            self.assertEqual(bar_1301["volume"], 43089.0)

    async def test_27_intraday_bulk_fastpath_uses_mem_when_continuous_and_falls_back_when_partial(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            st = ParquetStorage(Path(tmp))
            st.write_day_1m("2026-12-14", _make_sample_bars("2026-12-14", ["000001.SZ"]), finalize=True, auto_prune=False)
            now_pm = datetime(2026, 12, 15, 13, 35)
            today_bars = [
                {"symbol": "000001.SZ", "datetime": "2026-12-15 09:31:00", "open": 10.0, "high": 10.1, "low": 9.9, "close": 10.0, "volume": 100.0, "amount": 1000.0},
                {"symbol": "000001.SZ", "datetime": "2026-12-15 13:35:00", "open": 10.1, "high": 10.2, "low": 10.0, "close": 10.15, "volume": 200.0, "amount": 2030.0},
            ]
            with (
                patch("app.router_service.storage", st),
                patch("app.aggregator._MIN_FINALIZE_SYMBOLS", 1),
                patch("app.aggregator._MIN_FINALIZE_SH", 0),
                patch("app.aggregator._MIN_FINALIZE_SZ", 1),
                patch("app.aggregator._MIN_FINALIZE_BJ", 0),
                patch("app.aggregator.registry.all_symbols", return_value=[]),
                patch.object(http_sources, "fetch_recent_trading_days", new=AsyncMock(return_value=["2026-12-14", "2026-12-15"])),
                patch("app.router_service.aggregator.get_day_bars", return_value=today_bars),
            ):
                with patch("app.router_service.aggregator.has_intraday_coverage", return_value=True):
                    fast_rows = await router_service._try_local_1m_fastpath(
                        ["000001.SZ"],
                        "2026-12-14 15:00:00",
                        "2026-12-15 13:35:00",
                        "2026-12-15",
                        now_pm,
                        is_bulk=True,
                    )
                self.assertIsNotNone(fast_rows)
                assert fast_rows is not None
                self.assertEqual([r["datetime"] for r in fast_rows], [
                    "2026-12-14 15:00:00",
                    "2026-12-15 09:31:00",
                    "2026-12-15 13:35:00",
                ])

                with patch("app.router_service.aggregator.has_intraday_coverage", return_value=False):
                    fallback_rows = await router_service._try_local_1m_fastpath(
                        ["000001.SZ"],
                        "2026-12-14 15:00:00",
                        "2026-12-15 13:35:00",
                        "2026-12-15",
                        now_pm,
                        is_bulk=True,
                    )
                self.assertIsNone(fallback_rows)

    async def test_28_single_bj_symbol_not_short_circuited_by_empty_finalized_day(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            st = ParquetStorage(Path(tmp))
            st.write_day_1m("2026-12-18", _make_sample_bars("2026-12-18", ["000001.SZ"]), finalize=True, auto_prune=False)
            now_sat = datetime(2026, 12, 19, 10, 0)
            em_bars = _make_sample_bars("2026-12-18", ["920220.BJ"])
            with (
                patch("app.router_service.storage", st),
                patch("app.router_service.datetime") as mock_dt,
                patch("app.aggregator._MIN_FINALIZE_SYMBOLS", 1),
                patch("app.aggregator._MIN_FINALIZE_SH", 0),
                patch("app.aggregator._MIN_FINALIZE_SZ", 1),
                patch("app.aggregator._MIN_FINALIZE_BJ", 0),
                patch("app.aggregator.registry.all_symbols", return_value=[]),
                patch.object(http_sources, "fetch_recent_trading_days", new=AsyncMock(return_value=["2026-12-18"])),
                patch.object(http_sources, "fetch_qq_5d_1m_result", new=AsyncMock(return_value=([], True))),
                patch.object(http_sources, "fetch_eastmoney_1m_recent_result", new=AsyncMock(return_value=(em_bars, True))) as mock_em,
            ):
                mock_dt.now.return_value = now_sat.replace(tzinfo=_BJ)
                mock_dt.strptime = datetime.strptime
                mock_dt.fromtimestamp = datetime.fromtimestamp

                # 1) 单股查询 920220.BJ：不得被空日分区短路，必须回退东财
                rows = await router_service.handle_minute({
                    "symbols": ["920220.BJ"],
                    "freq": "1m",
                    "start_time": "2026-12-18 00:00:00",
                    "end_time": "2026-12-18 23:59:59",
                })
                self.assertEqual(len(rows), len(em_bars))
                self.assertEqual([r["datetime"] for r in rows], ["2026-12-18 09:31:00", "2026-12-18 15:00:00"])
                self.assertTrue(all(r["symbol"] == "920220.BJ" for r in rows))
                mock_em.assert_awaited_once()

                # 2) 周末空白窗口：0 外网直接返回 []
                mock_em.reset_mock()
                wk_rows = await router_service.handle_minute({
                    "symbols": ["920220.BJ"],
                    "freq": "1m",
                    "start_time": "2026-12-19 00:00:00",
                    "end_time": "2026-12-19 23:59:59",
                })
                self.assertEqual(wk_rows, [])
                mock_em.assert_not_awaited()

                # 3) 批量查询（is_bulk=True）：即使不含 920220.BJ 也走本地快路径不穿透外网
                fast_bulk = await router_service._try_local_1m_fastpath(
                    ["920220.BJ", "000001.SZ"],
                    "2026-12-18 00:00:00",
                    "2026-12-18 23:59:59",
                    "2026-12-19",
                    now_sat,
                    is_bulk=True,
                )
                self.assertIsNotNone(fast_bulk)
                assert fast_bulk is not None
                self.assertEqual({r["symbol"] for r in fast_bulk}, {"000001.SZ"})

    async def test_29_qq_day_bars_parses_3col_bj_format_and_reconcile_writes_bj(self) -> None:
        from app.providers.http_sources import _parse_qq_day_bars

        bj_raw = [
            "0930 53.09 136",
            "0931 53.40 534",
            "0932 53.62 802",
            "1300 52.50 15000",
            "1500 51.81 21298",
        ]
        bj_bars = _parse_qq_day_bars("920220.BJ", "20261222", bj_raw)
        self.assertEqual([b["datetime"] for b in bj_bars], [
            "2026-12-22 09:31:00",
            "2026-12-22 09:32:00",
            "2026-12-22 15:00:00",
        ])
        self.assertEqual([b["volume"] for b in bj_bars], [534.0, 268.0, 20496.0])
        self.assertEqual([b["amount"] for b in bj_bars], [
            round(534.0 * 100.0 * 53.40, 2),
            round(268.0 * 100.0 * 53.62, 2),
            round(20496.0 * 100.0 * 51.81, 2),
        ])

        # 沪深 4 段格式必须继续精确使用累计成交额差值
        sz_bars = _parse_qq_day_bars("000001.SZ", "20261222", [
            "0930 11.70 100 117000",
            "0931 11.75 300 352000",
            "0932 11.80 500 588000",
        ])
        self.assertEqual([b["amount"] for b in sz_bars], [352000.0, 236000.0])

        with tempfile.TemporaryDirectory() as tmp:
            st = ParquetStorage(Path(tmp))
            agg = IntradayAggregator()

            async def _fake_qq(sym: str) -> tuple[list[dict], bool]:
                return _make_sample_bars("2026-12-18", [sym]), True

            qq_mock = AsyncMock(side_effect=_fake_qq)
            em_mock = AsyncMock(return_value=[])
            with (
                patch("app.aggregator.storage", st),
                patch("app.aggregator._bj_now", return_value=datetime(2026, 12, 19, 10, 0)),
                patch("app.aggregator.registry.all_symbols", return_value=["000001.SZ", "920220.BJ"]),
                patch("app.aggregator.check_day_1m_completeness", return_value=(True, {"symbols": 2, "rows": 4, "full_symbols": 2, "full_ratio": 1.0, "max_dt": "2026-12-18 15:00:00"})),
                patch.object(http_sources, "fetch_qq_5d_1m_result", new=qq_mock),
                patch.object(http_sources, "fetch_eastmoney_1m_recent", new=em_mock),
            ):
                res = await agg.reconcile_with_tencent(days=5, auto_prune=False, force=True)
            self.assertEqual(res["status"], "ok")
            self.assertEqual(res["bj_symbols_ok"], 1)
            self.assertEqual(res["bj_symbols_total"], 1)
            self.assertEqual(qq_mock.await_count, 2)
            em_mock.assert_not_awaited()
            saved = st.read_day_1m("2026-12-18")
            self.assertEqual({r["symbol"] for r in saved}, {"000001.SZ", "920220.BJ"})
            self.assertEqual(len(saved), 4)

    async def test_30_eastmoney_1m_filters_auction_bars_to_canonical_trading_hours(self) -> None:
        fake_payload = {
            "data": {
                "trends": [
                    "2026-12-18 09:25,50.0,50.0,50.0,50.0,10,50000.0",
                    "2026-12-18 09:30,50.1,50.2,50.2,50.1,20,100000.0",
                    "2026-12-18 09:31,50.2,50.5,50.6,50.1,30,150000.0",
                    "2026-12-18 11:30,51.0,51.1,51.2,50.9,40,200000.0",
                    "2026-12-18 13:00,51.1,51.1,51.1,51.1,0,0.0",
                    "2026-12-18 13:01,51.1,51.2,51.3,51.0,50,250000.0",
                    "2026-12-18 15:00,50.3,50.34,50.4,50.2,60,300000.0",
                    "2026-12-18 15:05,50.34,50.34,50.34,50.34,5,25000.0",
                ]
            }
        }
        with patch.object(http_sources, "_get_eastmoney_json", new=AsyncMock(return_value=fake_payload)):
            bars = await http_sources.fetch_eastmoney_1m_recent("920220.BJ", ndays=1)
        self.assertEqual([b["datetime"] for b in bars], [
            "2026-12-18 09:31:00",
            "2026-12-18 11:30:00",
            "2026-12-18 13:01:00",
            "2026-12-18 15:00:00",
        ])

    def test_31_eastmoney_equity_shares_parser_schema_and_no_lookahead(self) -> None:
        import polars as pl
        from app.providers.shares_sync import build_shares_dataframe, parse_eastmoney_equity_rows

        raw = [
            # A+H 股：必须优先取 LISTED_A_SHARES 而非 UNLIMITED_SHARES
            {
                "SECUCODE": "601318.SH",
                "END_DATE": "2025-09-03 00:00:00",
                "NOTICE_DATE": "2025-09-03 00:00:00",
                "TOTAL_SHARES": 18107641995,
                "UNLIMITED_SHARES": 18107641995,
                "LISTED_A_SHARES": 10660065083,
            },
            # 财报公告日 > 报告期：必须取 NOTICE_DATE 防前泄
            {
                "SECUCODE": "000001.SZ",
                "END_DATE": "2026-06-30 00:00:00",
                "NOTICE_DATE": "2026-08-15 00:00:00",
                "TOTAL_SHARES": 19405918198,
                "UNLIMITED_SHARES": 19405684991,
                "LISTED_A_SHARES": 19405684991,
            },
            # 未来解禁公告 NOTICE_DATE < END_DATE：必须取 END_DATE 防提前生效
            {
                "SECUCODE": "920220.BJ",
                "END_DATE": "2026-06-29 00:00:00",
                "NOTICE_DATE": "2026-06-24 00:00:00",
                "TOTAL_SHARES": 66206262,
                "UNLIMITED_SHARES": 20735837,
                "LISTED_A_SHARES": 20735837,
            },
            # 重复主键 & 无效 B 股 / 零股本记录
            {
                "SECUCODE": "920220.BJ",
                "END_DATE": "2026-06-29 00:00:00",
                "NOTICE_DATE": "2026-06-24 00:00:00",
                "TOTAL_SHARES": 66206262,
                "UNLIMITED_SHARES": 20735837,
                "LISTED_A_SHARES": 20735837,
            },
            {
                "SECUCODE": "900901.SH",
                "END_DATE": "2026-06-30 00:00:00",
                "NOTICE_DATE": "2026-08-01 00:00:00",
                "TOTAL_SHARES": 1000,
                "UNLIMITED_SHARES": 1000,
                "LISTED_A_SHARES": 0,
            },
            {
                "SECUCODE": "000002.SZ",
                "END_DATE": "2026-06-30 00:00:00",
                "NOTICE_DATE": "2026-08-01 00:00:00",
                "TOTAL_SHARES": 0,
                "UNLIMITED_SHARES": 100,
                "LISTED_A_SHARES": 100,
            },
        ]
        records = parse_eastmoney_equity_rows(raw, valid_symbols={"601318.SH", "000001.SZ", "920220.BJ", "000002.SZ"})
        df = build_shares_dataframe(records)

        self.assertEqual(df.schema, {
            "symbol": pl.String,
            "period_end": pl.String,
            "announce_date": pl.String,
            "total_shares": pl.Float64,
            "float_shares": pl.Float64,
        })
        self.assertEqual(df.height, 3)
        by_sym = {r["symbol"]: r for r in df.to_dicts()}
        self.assertEqual(by_sym["601318.SH"]["float_shares"], 10660065083.0)
        self.assertEqual(by_sym["000001.SZ"]["announce_date"], "2026-08-15")
        self.assertEqual(by_sym["920220.BJ"]["announce_date"], "2026-06-29")

    def test_32_registry_preserves_exchange_on_shrink_and_cold_start_recovery(self) -> None:
        import polars as pl
        from app.symbols import InstrumentRegistry

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            tsp_dir = root / "tsp_data"
            cache_dir = root / "cache"
            inst_dir = tsp_dir / "instruments"
            etf_dir = tsp_dir / "instruments_etf"
            idx_dir = tsp_dir / "instruments_index"
            daily_dir = tsp_dir / "kline_daily" / "date=2026-12-22"
            for d in (inst_dir, etf_dir, idx_dir, daily_dir):
                d.mkdir(parents=True, exist_ok=True)

            sh_stocks = [f"60{i:04d}.SH" for i in range(1050)]
            sz_stocks = [f"00{i:04d}.SZ" for i in range(1050)]
            bj_stocks = [f"92{i:04d}.BJ" for i in range(150)]
            etfs_sh = [f"51{i:04d}.SH" for i in range(30)]
            etfs_sz = [f"15{i:04d}.SZ" for i in range(30)]
            idxs_sh = [f"000{i:03d}.SH" for i in range(30)]
            idxs_sz = [f"399{i:03d}.SZ" for i in range(30)]

            def _write_inst(path: Path, syms: list[str]) -> None:
                pl.DataFrame({"symbol": syms, "name": [f"N{s[:6]}" for s in syms]}).write_parquet(path)

            # 1) 热更新防整板块缩水：初版含完整 SH/SZ/BJ 与 ETF/指数
            _write_inst(inst_dir / "instruments.parquet", sh_stocks + sz_stocks + bj_stocks)
            _write_inst(etf_dir / "instruments_etf.parquet", etfs_sh + etfs_sz)
            _write_inst(idx_dir / "instruments_index.parquet", idxs_sh + idxs_sz)

            reg = InstrumentRegistry(tsp_data_dir=tsp_dir, cache_dir=cache_dir)
            reg.refresh_if_needed()
            self.assertEqual(len(reg._stocks), len(sh_stocks) + len(sz_stocks) + len(bj_stocks))

            # 模拟 TickFlow 503：BJ 股票、SZ ETF、SH 指数全部骤降为 0
            time.sleep(0.02)
            _write_inst(inst_dir / "instruments.parquet", sh_stocks + sz_stocks)
            _write_inst(etf_dir / "instruments_etf.parquet", etfs_sh)
            _write_inst(idx_dir / "instruments_index.parquet", idxs_sz)
            reg.refresh_if_needed()
            self.assertEqual(sum(1 for s in reg._stocks if s.endswith(".BJ")), 150)
            self.assertEqual(sum(1 for s in reg._etfs if s.endswith(".SZ")), 30)
            self.assertEqual(sum(1 for s in reg._indices if s.endswith(".SH")), 30)

            # 2) 冷启动缺 BJ 恢复：新实例启动时主维表无 BJ，但 kline_daily 有 BJ（同时混入 ETF/指数测试剔除）
            pl.DataFrame({"symbol": bj_stocks + etfs_sh[:5] + idxs_sh[:5]}).write_parquet(daily_dir / "part.parquet")
            reg_cold = InstrumentRegistry(tsp_data_dir=tsp_dir, cache_dir=cache_dir)
            reg_cold.refresh_if_needed()
            self.assertEqual(sum(1 for s in reg_cold._stocks if s.endswith(".BJ")), 150)
            self.assertFalse(any(s in reg_cold._stocks for s in etfs_sh[:5]))
            self.assertFalse(any(s in reg_cold._stocks for s in idxs_sh[:5]))
            self.assertEqual(reg_cold.infer_asset_type("920001.BJ"), "stock")

    async def test_33_single_stock_today_1m_misses_memory_falls_back_to_upstream(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            st = ParquetStorage(Path(tmp))
            now_close = datetime(2026, 12, 23, 15, 2)
            qq_bars = _make_sample_bars("2026-12-23", ["920978.BJ"])
            with (
                patch("app.router_service.storage", st),
                patch("app.router_service.datetime") as mock_dt,
                patch("app.router_service.aggregator.has_intraday_coverage", return_value=True),
                patch("app.router_service.aggregator.has_memory_coverage", return_value=True),
                patch("app.router_service.aggregator.get_today_bars", return_value=[]),
                patch.object(http_sources, "fetch_recent_trading_days", new=AsyncMock(return_value=["2026-12-22", "2026-12-23"])),
                patch.object(http_sources, "fetch_qq_intraday_1m", new=AsyncMock(return_value=qq_bars)) as mock_qq,
            ):
                mock_dt.now.return_value = now_close.replace(tzinfo=_BJ)
                mock_dt.strptime = datetime.strptime
                mock_dt.fromtimestamp = datetime.fromtimestamp
                rows = await router_service.handle_minute({
                    "symbols": ["920978.BJ"],
                    "freq": "1m",
                    "start_time": "2026-12-23 00:00:00",
                    "end_time": "2026-12-23 23:59:59",
                })
            mock_qq.assert_awaited_once_with("920978.BJ")
            self.assertEqual(len(rows), 2)
            self.assertEqual([r["datetime"] for r in rows], ["2026-12-23 09:31:00", "2026-12-23 15:00:00"])

    async def test_34_by_symbol_cache_does_not_return_morning_partial_bars_after_close(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            st = ParquetStorage(Path(tmp))
            # 1) 模拟盘中 10:30 缓存过的半截数据
            morning_bar = [{
                "symbol": "920978.BJ",
                "datetime": "2026-12-23 10:30:00",
                "open": 20.0, "high": 20.5, "low": 19.9, "close": 20.2,
                "volume": 100.0, "amount": 202000.0,
            }]
            st.upsert_symbol_bars("920978.BJ", "stock", "1m", morning_bar)
            full_today = _make_sample_bars("2026-12-23", ["920978.BJ"])
            now_after = datetime(2026, 12, 23, 15, 10)
            with (
                patch("app.router_service.storage", st),
                patch("app.router_service.datetime") as mock_dt,
                patch("app.router_service.aggregator.has_intraday_coverage", return_value=False),
                patch("app.router_service.aggregator.has_memory_coverage", return_value=False),
                patch("app.router_service.aggregator.has_full_day_coverage", return_value=False),
                patch("app.router_service.aggregator.get_today_bars", return_value=[]),
                patch.object(http_sources, "fetch_qq_intraday_1m", new=AsyncMock(return_value=full_today)) as mock_qq,
            ):
                mock_dt.now.return_value = now_after.replace(tzinfo=_BJ)
                mock_dt.strptime = datetime.strptime
                mock_dt.fromtimestamp = datetime.fromtimestamp
                rows = await router_service._fetch_single_symbol_minute(
                    "920978.BJ",
                    datetime(2026, 12, 23, 0, 0, 0),
                    datetime(2026, 12, 23, 23, 59, 59),
                    "stock",
                    "1m",
                )
            mock_qq.assert_awaited_once_with("920978.BJ")
            self.assertEqual(rows[-1]["datetime"], "2026-12-23 15:00:00")

            # 2) 已收盘历史日（含 15:00:00）用 23:59:59 查询必须命中本地缓存不打外网
            hist_day = _make_sample_bars("2026-12-22", ["920978.BJ"])
            st.upsert_symbol_bars("920978.BJ", "stock", "1m", hist_day)
            with (
                patch("app.router_service.storage", st),
                patch("app.router_service.datetime") as mock_dt,
                patch.object(http_sources, "fetch_qq_5d_1m_result", new=AsyncMock(return_value=([], True))) as mock_qq5,
            ):
                mock_dt.now.return_value = now_after.replace(tzinfo=_BJ)
                mock_dt.strptime = datetime.strptime
                mock_dt.fromtimestamp = datetime.fromtimestamp
                hist_rows = await router_service._fetch_single_symbol_minute(
                    "920978.BJ",
                    datetime(2026, 12, 22, 0, 0, 0),
                    datetime(2026, 12, 22, 23, 59, 59),
                    "stock",
                    "1m",
                )
            mock_qq5.assert_not_awaited()
            self.assertEqual([r["datetime"] for r in hist_rows], ["2026-12-22 09:31:00", "2026-12-22 15:00:00"])

    async def test_35_single_stock_multiday_fastpath_detects_single_day_gap(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            st = ParquetStorage(Path(tmp))
            st.write_day_1m("2026-12-18", _make_sample_bars("2026-12-18", ["000001.SZ", "920978.BJ"]), finalize=True, auto_prune=False)
            st.write_day_1m("2026-12-21", _make_sample_bars("2026-12-21", ["000001.SZ"]), finalize=True, auto_prune=False)
            now_tue = datetime(2026, 12, 22, 10, 0)
            with (
                patch("app.router_service.storage", st),
                patch("app.aggregator._MIN_FINALIZE_SYMBOLS", 1),
                patch("app.aggregator._MIN_FINALIZE_SH", 0),
                patch("app.aggregator._MIN_FINALIZE_SZ", 1),
                patch("app.aggregator._MIN_FINALIZE_BJ", 0),
                patch("app.aggregator.registry.all_symbols", return_value=[]),
                patch.object(http_sources, "fetch_recent_trading_days", new=AsyncMock(return_value=["2026-12-18", "2026-12-21"])),
            ):
                # 单股缺 12-21 当日：必须返回 None 触发回退补拉
                res_single = await router_service._try_local_1m_fastpath(
                    ["920978.BJ"], "2026-12-18 00:00:00", "2026-12-21 23:59:59", "2026-12-22", now_tue, is_bulk=False
                )
                self.assertIsNone(res_single)

                # 大批量仍保持 0 外网秒返
                res_bulk = await router_service._try_local_1m_fastpath(
                    ["920978.BJ", "000001.SZ"], "2026-12-18 00:00:00", "2026-12-21 23:59:59", "2026-12-22", now_tue, is_bulk=True
                )
                self.assertIsNotNone(res_bulk)
                assert res_bulk is not None
                self.assertEqual(len(res_bulk), 6)

    async def test_36_handle_full_minute_small_batch_requires_all_symbols_present(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            st = ParquetStorage(Path(tmp))
            now_pm = datetime(2026, 12, 23, 14, 0)
            only_sz = _make_sample_bars("2026-12-23", ["000001.SZ"])
            bj_bars = _make_sample_bars("2026-12-23", ["920978.BJ"])

            async def _fake_single(sym, *_args, **_kwargs):
                return only_sz if sym == "000001.SZ" else bj_bars

            with (
                patch("app.router_service.storage", st),
                patch("app.router_service.datetime") as mock_dt,
                patch("app.router_service.aggregator.has_intraday_coverage", return_value=True),
                patch("app.router_service.aggregator.get_today_bars", return_value=only_sz),
                patch("app.router_service._fetch_single_symbol_minute", side_effect=_fake_single) as mock_single,
            ):
                mock_dt.now.return_value = now_pm.replace(tzinfo=_BJ)
                mock_dt.strptime = datetime.strptime
                mock_dt.fromtimestamp = datetime.fromtimestamp
                rows = await router_service.handle_full_minute({"symbols": ["000001.SZ", "920978.BJ"]})
            self.assertEqual(mock_single.await_count, 2)
            self.assertEqual({r["symbol"] for r in rows}, {"000001.SZ", "920978.BJ"})

    async def test_37_handle_daily_snapshot_heals_missing_symbols_without_refetching_suspended(self) -> None:
        now_after = datetime(2026, 12, 23, 15, 30)
        now_ts = now_after.replace(tzinfo=_BJ).timestamp()
        quotes = [
            {
                "symbol": f"{i:06d}.SZ",
                "trade_date": "2026-12-23",
                "open": 10.0, "high": 10.5, "low": 9.9, "last_price": 10.2,
                "volume": 1000.0, "amount": 1020000.0, "timestamp": int(now_ts * 1000),
            }
            for i in range(3000)
        ]
        # 加入一只停牌股（已在 qmap 中但 volume=0），不得触发重拉
        quotes.append({
            "symbol": "000999.SZ",
            "trade_date": "2026-12-23",
            "open": 0.0, "high": 0.0, "low": 0.0, "last_price": 5.0,
            "volume": 0.0, "amount": 0.0, "timestamp": int(now_ts * 1000),
        })
        healed_bj = [{
            "symbol": "920978.BJ",
            "trade_date": "2026-12-23",
            "open": 20.01, "high": 22.18, "low": 19.92, "last_price": 21.44,
            "volume": 81100.0, "amount": 170000000.0, "timestamp": int(now_ts * 1000),
        }]
        with (
            patch("app.router_service.datetime") as mock_dt,
            patch("app.router_service.time.time", return_value=now_ts),
            patch("app.router_service.aggregator.get_cached_quotes_with_ts", return_value=(quotes, now_ts)),
            patch.object(http_sources, "fetch_recent_trading_days", new=AsyncMock(return_value=["2026-12-22", "2026-12-23"])),
            patch.object(http_sources, "fetch_qq_quotes_batch", new=AsyncMock(return_value=healed_bj)) as mock_batch,
        ):
            mock_dt.now.return_value = now_after.replace(tzinfo=_BJ)
            mock_dt.strptime = datetime.strptime
            mock_dt.fromtimestamp = datetime.fromtimestamp
            rows = await router_service.handle_daily({
                "symbols": ["000001.SZ", "000999.SZ", "920978.BJ"],
                "start_time": "2026-12-23",
                "end_time": "2026-12-23",
            })
        # 仅定向补拉不在 qmap 的 920978.BJ，不包含停牌股 000999.SZ
        mock_batch.assert_awaited_once()
        self.assertEqual(mock_batch.await_args.args[0], ["920978.BJ"])
        self.assertEqual({r["symbol"] for r in rows}, {"000001.SZ", "920978.BJ"})

    def test_38_check_day_1m_completeness_dataframe_matches_dict_rules(self) -> None:
        import polars as pl

        bars_ok = _make_sample_bars("2026-12-23", ["600519.SH", "000001.SZ", "920220.BJ"])
        df_ok = ParquetStorage._bars_to_df(bars_ok)
        with (
            patch("app.aggregator._MIN_FINALIZE_SYMBOLS", 3),
            patch("app.aggregator._MIN_FINALIZE_ROWS", 6),
            patch("app.aggregator._MIN_BARS_PER_FULL_SYMBOL", 2),
            patch("app.aggregator._MIN_FINALIZE_SH", 1),
            patch("app.aggregator._MIN_FINALIZE_SZ", 1),
            patch("app.aggregator._MIN_FINALIZE_BJ", 1),
        ):
            ok_df, meta_df = check_day_1m_completeness("2026-12-23", df_ok)
            ok_list, meta_list = check_day_1m_completeness("2026-12-23", bars_ok)
            self.assertTrue(ok_df)
            self.assertEqual(ok_df, ok_list)
            self.assertEqual(meta_df, meta_list)

            # 缺北交所必须被拒绝
            df_no_bj = df_ok.filter(~pl.col("symbol").str.ends_with(".BJ"))
            ok_nob, meta_nob = check_day_1m_completeness("2026-12-23", df_no_bj)
            self.assertFalse(ok_nob)
            self.assertEqual(meta_nob["exchanges"]["BJ"], 0)

            # 早退（未到 15:00）必须被拒绝
            df_early = df_ok.filter(pl.col("datetime") < "2026-12-23 15:00:00")
            ok_early, meta_early = check_day_1m_completeness("2026-12-23", df_early)
            self.assertFalse(ok_early)
            self.assertFalse(meta_early["has_close_bar"])

            # 空 DataFrame 必须被拒绝
            ok_empty, meta_empty = check_day_1m_completeness("2026-12-23", pl.DataFrame())
            self.assertFalse(ok_empty)
            self.assertEqual(meta_empty["rows"], 0)

    async def test_39_reconcile_skips_healthy_days_self_heals_missing_bj_and_trims_memory(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            st = ParquetStorage(Path(tmp))
            agg = IntradayAggregator()
            syms = ["600519.SH", "000001.SZ", "920220.BJ"]

            # Day 1 (12-22) 已健康封账（SH+SZ+BJ）；Day 2 (12-23) 虽已封账但缺 BJ（脏封账）
            st.write_day_1m("2026-12-22", _make_sample_bars("2026-12-22", syms), finalize=True, auto_prune=False)
            st.write_day_1m("2026-12-23", _make_sample_bars("2026-12-23", ["600519.SH", "000001.SZ"]), finalize=True, auto_prune=False)
            day1_path = st._daily_dir / "2026-12-22.parquet"
            day1_mtime_before = day1_path.stat().st_mtime_ns

            async def _fake_qq(sym: str) -> tuple[list[dict], bool]:
                return _make_sample_bars("2026-12-22", [sym]) + _make_sample_bars("2026-12-23", [sym]), True

            with (
                patch("app.aggregator.storage", st),
                patch("app.aggregator._RECONCILE_CHUNK_SIZE", 2),
                patch("app.aggregator._MIN_FINALIZE_SYMBOLS", 2),
                patch("app.aggregator._MIN_FINALIZE_ROWS", 4),
                patch("app.aggregator._MIN_BARS_PER_FULL_SYMBOL", 2),
                patch("app.aggregator._MIN_FINALIZE_SH", 1),
                patch("app.aggregator._MIN_FINALIZE_SZ", 1),
                patch("app.aggregator._MIN_FINALIZE_BJ", 1),
                patch("app.aggregator.registry.all_symbols", return_value=syms),
                patch("app.aggregator._bj_now", return_value=datetime(2026, 12, 24, 10, 0)),
                patch("app.aggregator._trim_malloc") as mock_trim,
                patch.object(http_sources, "fetch_qq_5d_1m_result", new=AsyncMock(side_effect=_fake_qq)),
            ):
                res = await agg.reconcile_with_tencent(days=5, auto_prune=False, force=False)

            self.assertEqual(res["status"], "ok")
            self.assertEqual(res["written"], {"2026-12-23": 6})
            self.assertEqual(day1_path.stat().st_mtime_ns, day1_mtime_before)
            counts_23 = st.day_exchange_counts("2026-12-23")
            self.assertEqual(counts_23, {"SH": 1, "SZ": 1, "BJ": 1, "total": 3})
            self.assertGreaterEqual(mock_trim.call_count, 1)

    def test_40_day_exchange_counts_cache_invalidates_on_write_and_prune(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            st = ParquetStorage(Path(tmp))
            self.assertIsNone(st.day_exchange_counts("2026-12-22"))

            st.write_day_1m("2026-12-22", _make_sample_bars("2026-12-22", ["600519.SH", "000001.SZ"]), finalize=True, auto_prune=False)
            self.assertEqual(st.day_exchange_counts("2026-12-22"), {"SH": 1, "SZ": 1, "BJ": 0, "total": 2})

            # 覆写补齐 BJ 后，必须立即失效旧缓存返回最新计数
            st.write_day_1m("2026-12-22", _make_sample_bars("2026-12-22", ["600519.SH", "000001.SZ", "920220.BJ"]), finalize=True, auto_prune=False)
            self.assertEqual(st.day_exchange_counts("2026-12-22"), {"SH": 1, "SZ": 1, "BJ": 1, "total": 3})

            # 清理过期分区后必须失效缓存并返回 None
            st.write_day_1m("2026-12-23", _make_sample_bars("2026-12-23", ["600519.SH"]), finalize=True, auto_prune=False)
            removed = st.prune_full_minute_partitions(1)
            self.assertEqual(removed, 1)
            self.assertIsNone(st.day_exchange_counts("2026-12-22"))
            self.assertEqual(st.day_exchange_counts("2026-12-23"), {"SH": 1, "SZ": 0, "BJ": 0, "total": 1})

    async def test_41_reconcile_merges_with_existing_partition_without_losing_symbols(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            st = ParquetStorage(Path(tmp))
            agg = IntradayAggregator()
            day = "2026-12-23"
            old_syms = [f"60{i:04d}.SH" for i in range(6)] + [f"00{i:04d}.SZ" for i in range(6)]
            st.write_day_1m(day, _make_sample_bars(day, old_syms), finalize=True, auto_prune=False)
            # 本轮北交所到达，但 4 只深市标的超时返回空
            new_syms = [f"60{i:04d}.SH" for i in range(6)] + [f"00{i:04d}.SZ" for i in range(2)] + ["920220.BJ"]

            async def _fake_qq(sym: str) -> tuple[list[dict], bool]:
                return (_make_sample_bars(day, [sym]) if sym in new_syms else []), True

            with (
                patch("app.aggregator.storage", st),
                patch("app.aggregator.registry.all_symbols", return_value=old_syms + ["920220.BJ"]),
                patch("app.aggregator._MIN_FINALIZE_SYMBOLS", 8),
                patch("app.aggregator._MIN_FINALIZE_ROWS", 16),
                patch("app.aggregator._MIN_BARS_PER_FULL_SYMBOL", 2),
                patch("app.aggregator._MIN_FINALIZE_SH", 1),
                patch("app.aggregator._MIN_FINALIZE_SZ", 1),
                patch("app.aggregator._MIN_FINALIZE_BJ", 1),
                patch("app.aggregator._bj_now", return_value=datetime(2026, 12, 24, 10, 0)),
                patch("app.aggregator._trim_malloc"),
                patch.object(http_sources, "fetch_qq_5d_1m_result", new=AsyncMock(side_effect=_fake_qq)),
            ):
                res = await agg.reconcile_with_tencent(days=5, auto_prune=False)

            self.assertEqual(res["written"].get(day), 26)
            after_syms = {r["symbol"] for r in st.read_day_1m(day)}
            self.assertEqual(after_syms, set(old_syms) | {"920220.BJ"})

    def test_42_completeness_rejects_missing_close_bar_majority_and_dynamic_baseline_health(self) -> None:
        import polars as pl
        from app.aggregator import is_day_partition_healthy

        slots = [
            f"2026-12-23 {h:02d}:{m:02d}:00"
            for h, m in [(9, x) for x in range(31, 60)]
            + [(10, x) for x in range(60)]
            + [(11, x) for x in range(31)]
            + [(13, x) for x in range(1, 60)]
            + [(14, x) for x in range(60)]
        ][:235]
        syms = [f"60{i:04d}.SH" for i in range(1200)] + [f"00{i:04d}.SZ" for i in range(2700)] + [f"92{i:04d}.BJ" for i in range(200)]
        df = pl.DataFrame({
            "symbol": [s for s in syms for _ in slots],
            "datetime": slots * len(syms),
        }).with_columns(*(pl.lit(10.0).alias(c) for c in ("open", "high", "low", "close", "volume", "amount")))
        # 仅 1 只标的带 15:00 bar，其余全部缺最后 5 分钟，必须被拒
        df = pl.concat([df, pl.DataFrame({
            "symbol": ["000001.SH"], "datetime": ["2026-12-23 15:00:00"],
            "open": [10.0], "high": [10.0], "low": [10.0], "close": [10.0], "volume": [1.0], "amount": [10.0],
        })])
        ok, meta = check_day_1m_completeness("2026-12-23", df)
        self.assertFalse(ok)
        self.assertFalse(meta["has_close_bar"])
        self.assertLess(meta["close_ratio"], 0.01)

        # 动态基线健康检查：较健康日 SH 少 225 只 (>2%) 必须判不健康
        ref = {"SH": 3512, "SZ": 4064, "BJ": 361, "total": 7937}
        reg = {"SH": 3739, "SZ": 4294, "BJ": 361, "total": 8394}
        with tempfile.TemporaryDirectory() as tmp:
            st = ParquetStorage(Path(tmp))
            with (
                patch("app.aggregator.storage", st),
                patch.object(st, "is_day_finalized", return_value=True),
                patch.object(st, "day_exchange_counts", return_value={"SH": 3288, "SZ": 4063, "BJ": 361, "total": 7712}),
            ):
                self.assertFalse(is_day_partition_healthy("2026-12-22", ref_counts=ref, reg_counts=reg))
            with (
                patch("app.aggregator.storage", st),
                patch.object(st, "is_day_finalized", return_value=True),
                patch.object(st, "day_exchange_counts", return_value={"SH": 3512, "SZ": 4064, "BJ": 361, "total": 7937}),
            ):
                self.assertTrue(is_day_partition_healthy("2026-12-23", ref_counts=ref, reg_counts=reg))

    async def test_43_backfill_limit_and_unfinalized_write_never_overwrite_finalized_day(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            st = ParquetStorage(Path(tmp))
            day = "2026-12-23"
            full_syms = [f"{i:06d}.SZ" for i in range(20)]
            st.write_day_1m(day, _make_sample_bars(day, full_syms), finalize=True, auto_prune=False)

            # 1) write_day_1m(finalize=False) 必须拒绝覆盖已封账日分区
            cnt = st.write_day_1m(day, _make_sample_bars(day, ["000001.SZ"]), finalize=False, auto_prune=False)
            self.assertEqual(cnt, 0)
            self.assertEqual(len(st.read_day_1m(day)), 40)

            # 2) backfill --limit 1 必须只写 .limit_test.part，不污染正式分区
            with (
                patch.object(backfill_history, "storage", st),
                patch.object(backfill_history.registry, "all_symbols", return_value=full_syms),
                patch.object(backfill_history.http_sources, "fetch_qq_5d_1m", new=AsyncMock(side_effect=lambda s: _make_sample_bars(day, [s]))),
                patch.object(backfill_history.http_sources, "close", new=AsyncMock()),
                patch.object(backfill_history, "_bj_now", return_value=datetime(2026, 12, 24, 11, 0)),
            ):
                await backfill_history.run_backfill("1m", 5, 2, True, True, limit=1)
            self.assertTrue(st.is_day_finalized(day))
            self.assertEqual(len(st.read_day_1m(day)), 40)
            self.assertTrue((st._daily_dir / f"{day}.tmp.limit_test.part").exists())

    async def test_44_corrupt_finalized_json_aborts_reconcile_before_any_upstream_call(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            st = ParquetStorage(Path(tmp))
            st._finalized_path.write_text("", encoding="utf-8")
            agg = IntradayAggregator()
            qq_mock = AsyncMock(return_value=[])
            with (
                patch("app.aggregator.storage", st),
                patch("app.aggregator.registry.all_symbols", return_value=["600519.SH", "000001.SZ", "920220.BJ"]),
                patch("app.aggregator._trim_malloc"),
                patch.object(http_sources, "fetch_qq_5d_1m", new=qq_mock),
            ):
                with self.assertRaises(RuntimeError):
                    await agg.reconcile_with_tencent(days=5, auto_prune=False)
            self.assertEqual(qq_mock.await_count, 0)
            self.assertFalse(agg._reconciling)

    def test_45_tmp_residue_cleaned_and_latest_day_str_ignores_non_date_files(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            st = ParquetStorage(Path(tmp))
            st.write_day_1m("2026-12-23", _make_sample_bars("2026-12-23", ["000001.SZ"]), finalize=True, auto_prune=False)
            residue = st._daily_dir / "2026-12-23.tmp.1.parquet"
            residue.write_bytes(b"PAR1-garbage")
            # 即使存在残留文件，latest_day_str 也必须正确返回正式分区日期
            self.assertEqual(st.latest_day_str(), "2026-12-23")
            # 重新初始化时自动清理残留 tmp 文件
            st2 = ParquetStorage(Path(tmp))
            self.assertFalse(residue.exists())
            self.assertEqual(st2.latest_day_str(), "2026-12-23")

    async def test_46_multi_period_network_outage_never_poisons_neg_cache(self) -> None:
        backup = dict(router_service._EMPTY_CACHE)
        try:
            router_service._EMPTY_CACHE.clear()
            with tempfile.TemporaryDirectory() as tmp:
                st = ParquetStorage(Path(tmp))
                with (
                    patch("app.router_service.storage", st),
                    patch.object(http_sources, "fetch_sina_kline_result", new=AsyncMock(return_value=([], False))),
                    patch.object(http_sources, "fetch_eastmoney_kline_result", new=AsyncMock(return_value=([], False))),
                    patch.object(http_sources, "fetch_qq_mkline_result", new=AsyncMock(return_value=([], False))),
                ):
                    r1 = await router_service._fetch_single_symbol_minute(
                        "600519.SH", datetime(2026, 12, 20), datetime(2026, 12, 24, 15, 0), "stock", "5m"
                    )
                self.assertEqual(r1, [])
                self.assertEqual(len(router_service._EMPTY_CACHE), 0)

                good = [{"symbol": "600519.SH", "datetime": "2026-12-24 09:35:00", "open": 1.0, "high": 1.0, "low": 1.0, "close": 1.0, "volume": 1.0, "amount": 1.0}]
                with (
                    patch("app.router_service.storage", st),
                    patch.object(http_sources, "fetch_sina_kline_result", new=AsyncMock(return_value=(good, True))) as sina_mock,
                ):
                    r2 = await router_service._fetch_single_symbol_minute(
                        "600519.SH", datetime(2026, 12, 20), datetime(2026, 12, 24, 15, 0), "stock", "5m"
                    )
                self.assertEqual(sina_mock.await_count, 1)
                self.assertEqual(len(r2), 1)
        finally:
            router_service._EMPTY_CACHE.clear()
            router_service._EMPTY_CACHE.update(backup)

    async def test_47_stale_trading_calendar_does_not_short_circuit_real_trading_day(self) -> None:
        old_days = list(http_sources._cal_days)
        old_ts, old_date, old_hhmm = http_sources._cal_ts, http_sources._cal_bj_date, http_sources._cal_bj_hhmm
        old_stale, old_fail = http_sources._cal_stale, http_sources._cal_last_fail_ts
        try:
            http_sources._cal_days = ["2026-12-22", "2026-12-23"]
            http_sources._cal_ts = 0.0
            http_sources._cal_bj_date = ""
            http_sources._cal_stale = False
            http_sources._cal_last_fail_ts = 0.0
            expected = [{"symbol": "000001.SZ", "date": "2026-12-24", "open": 10.0, "high": 10.2, "low": 9.9, "close": 10.1, "volume": 100.0, "amount": 1000.0}]
            now_post = datetime(2026, 12, 24, 21, 0)
            with (
                patch("app.router_service.datetime") as mock_dt,
                patch.object(http_sources, "fetch_qq_5d_1m", new=AsyncMock(return_value=[])),
                patch.object(http_sources, "fetch_qq_daily_result", new=AsyncMock(return_value=(expected, True))) as hist_mock,
            ):
                mock_dt.now.return_value = now_post.replace(tzinfo=_BJ)
                mock_dt.strptime = datetime.strptime
                mock_dt.fromtimestamp = datetime.fromtimestamp
                rows = await router_service.handle_daily({
                    "symbols": ["000001.SZ"],
                    "start_time": "2026-12-24T00:00:00",
                    "end_time": "2026-12-24T00:00:00",
                })
            self.assertTrue(http_sources.cal_is_stale)
            self.assertEqual(hist_mock.await_count, 1)
            self.assertEqual(len(rows), 1)
        finally:
            http_sources._cal_days = old_days
            http_sources._cal_ts = old_ts
            http_sources._cal_bj_date = old_date
            http_sources._cal_bj_hhmm = old_hhmm
            http_sources._cal_stale = old_stale
            http_sources._cal_last_fail_ts = old_fail

    async def test_48_depth5_outputs_timestamp_and_drops_missing_levels_while_keeping_limit_zero(self) -> None:
        parts = [""] * 40
        parts[1], parts[2], parts[3], parts[4], parts[5], parts[6] = "测试ETF", "510300", "4.00", "3.95", "3.98", "1000"
        parts[9], parts[10] = "4.00", "200"
        parts[19], parts[20] = "0.00", "0"
        parts[30] = "20261224145900"
        parts[33], parts[34], parts[35] = "4.02", "3.96", "4.00/1000/400000"
        rec = _parse_qq_quote_line("sh510300", "~".join(parts), {"sh510300": "510300.SH"})
        assert rec is not None
        self.assertEqual(rec["bids"], [[4.0, 200]])
        self.assertEqual(rec["asks"], [[0.0, 0]])
        with patch.object(http_sources, "fetch_qq_quotes_batch", new=AsyncMock(return_value=[rec])):
            rows = await router_service.handle_depth5({"symbols": ["510300.SH"]})
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["timestamp"], _parse_qq_timestamp("20261224145900"))
        self.assertEqual(rows[0]["asks"], [[0.0, 0]])
        self.assertEqual(rows[0]["bids"], [[4.0, 200]])

    async def test_49_handle_full_minute_cold_start_never_returns_partial_or_yesterday_for_today(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            st = ParquetStorage(Path(tmp))
            st.write_day_1m("2026-12-23", _make_sample_bars("2026-12-23", ["000001.SZ", "600519.SH"]), finalize=True, auto_prune=False)
            now_mid = datetime(2026, 12, 24, 14, 0)
            bulk_syms = [f"{i:06d}.SZ" for i in range(10)]
            with (
                patch("app.router_service.storage", st),
                patch("app.router_service.datetime") as mock_dt,
                patch("app.router_service.aggregator.has_intraday_coverage", return_value=False),
                patch("app.router_service.aggregator.has_memory_coverage", return_value=False),
                patch("app.router_service.aggregator.get_today_bars", return_value=_make_sample_bars("2026-12-24", ["000001.SZ"])),
            ):
                mock_dt.now.return_value = now_mid.replace(tzinfo=_BJ)
                mock_dt.strptime = datetime.strptime
                mock_dt.fromtimestamp = datetime.fromtimestamp
                rows = await router_service.handle_full_minute({"symbols": bulk_syms})
            self.assertEqual(rows, [])

    def test_50_cumulative_volume_regression_and_nan_safe_float(self) -> None:
        from starlette.responses import JSONResponse
        from app.providers.http_sources import _safe_float

        agg = IntradayAggregator()

        def _tick(hh: int, mm: int, ss: int, vol: float) -> None:
            t = datetime(2026, 12, 24, hh, mm, ss)
            ms = int(t.replace(tzinfo=_BJ).timestamp() * 1000)
            with patch("app.aggregator._bj_now", return_value=t), patch("app.aggregator.time.time", return_value=ms / 1000.0):
                agg.ingest_quotes([{"symbol": "000001.SZ", "last_price": 10.0, "volume": vol, "amount": vol * 1000.0, "timestamp": ms}])

        _tick(9, 40, 0, 1000.0)
        _tick(9, 40, 10, 1010.0)
        _tick(9, 40, 20, 990.0)
        _tick(9, 40, 30, 1020.0)
        total_vol = sum(b["volume"] for b in agg._bars["000001.SZ"].values())
        self.assertEqual(total_vol, 20.0)

        self.assertIsNone(_safe_float("nan"))
        self.assertIsNone(_safe_float("inf"))
        self.assertIsNone(_safe_float("-inf"))
        self.assertEqual(_safe_float("12.34"), 12.34)
        JSONResponse({"val": _safe_float("nan")})

    def test_51_upsert_symbol_bars_raises_on_corrupt_existing_and_df_cache_checks_mtime(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            st = ParquetStorage(Path(tmp))
            # 1) 损坏的按标的缓存文件不得被静默覆盖
            sym_path = st._symbol_path("600519.SH", "stock", "5m")
            sym_path.parent.mkdir(parents=True, exist_ok=True)
            sym_path.write_bytes(b"CORRUPT-DATA")
            with self.assertRaises(Exception):
                st.upsert_symbol_bars("600519.SH", "stock", "5m", _make_sample_bars("2026-12-24", ["600519.SH"]))
            self.assertEqual(sym_path.read_bytes(), b"CORRUPT-DATA")

            # 2) _df_cache 必须校验 mtime，跨进程覆写后立即可见新数据
            st.write_day_1m("2026-12-24", _make_sample_bars("2026-12-24", ["000001.SZ"]), finalize=True, auto_prune=False)
            self.assertEqual(len(st.read_day_1m("2026-12-24")), 2)
            time.sleep(0.02)
            st_other = ParquetStorage(Path(tmp))
            st_other.write_day_1m("2026-12-24", _make_sample_bars("2026-12-24", ["000001.SZ", "600519.SH"]), finalize=True, auto_prune=False)
            self.assertEqual(len(st.read_day_1m("2026-12-24")), 4)

    async def test_52_reconcile_network_outage_never_blacklists_and_skips_only_confirmed_empty_same_day(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            st = ParquetStorage(Path(tmp))
            agg = IntradayAggregator()
            syms3 = ["600519.SH", "000001.SZ", "920220.BJ"]
            with (
                patch("app.aggregator.storage", st),
                patch("app.aggregator.registry.all_symbols", return_value=syms3),
                patch("app.aggregator._bj_now", return_value=datetime(2026, 12, 24, 15, 10)),
                patch("app.aggregator._trim_malloc"),
                patch.object(http_sources, "fetch_qq_5d_1m_result", new=AsyncMock(return_value=([], False))),
            ):
                await agg.reconcile_with_tencent(days=1, auto_prune=False)
                await agg.reconcile_with_tencent(days=1, auto_prune=False)
            self.assertEqual(agg._reconcile_empty_skip_until, {})

            # 恢复后必须正常请求全部 3 只标的
            rec_mock = AsyncMock(side_effect=lambda s: (_make_sample_bars("2026-12-24", [s]), True))
            with (
                patch("app.aggregator.storage", st),
                patch("app.aggregator.registry.all_symbols", return_value=syms3),
                patch("app.aggregator._MIN_FINALIZE_SYMBOLS", 2),
                patch("app.aggregator._MIN_FINALIZE_ROWS", 4),
                patch("app.aggregator._MIN_BARS_PER_FULL_SYMBOL", 2),
                patch("app.aggregator._MIN_FINALIZE_SH", 1),
                patch("app.aggregator._MIN_FINALIZE_SZ", 1),
                patch("app.aggregator._MIN_FINALIZE_BJ", 1),
                patch("app.aggregator._bj_now", return_value=datetime(2026, 12, 24, 15, 25)),
                patch("app.aggregator._trim_malloc"),
                patch.object(http_sources, "fetch_qq_5d_1m_result", new=rec_mock),
            ):
                res = await agg.reconcile_with_tencent(days=1, auto_prune=False)
            self.assertEqual(rec_mock.await_count, 3)
            self.assertEqual(res["written"].get("2026-12-24"), 6)

            # 确认 ok=True 空返回连续 2 轮：当日跳过，但跨日必须清空以便停牌复牌股次日立即拉取
            with (
                patch("app.aggregator.storage", st),
                patch("app.aggregator.registry.all_symbols", return_value=syms3),
                patch("app.aggregator._bj_now", return_value=datetime(2026, 12, 24, 16, 0)),
                patch("app.aggregator._trim_malloc"),
                patch.object(http_sources, "fetch_qq_5d_1m_result", new=AsyncMock(return_value=([], True))),
            ):
                await agg.reconcile_with_tencent(days=1, auto_prune=False)
                await agg.reconcile_with_tencent(days=1, auto_prune=False)
            self.assertEqual(len(agg._reconcile_empty_skip_until), 3)

            next_day_mock = AsyncMock(side_effect=lambda s: (_make_sample_bars("2026-12-25", [s]), True))
            with (
                patch("app.aggregator.storage", st),
                patch("app.aggregator.registry.all_symbols", return_value=syms3),
                patch("app.aggregator._bj_now", return_value=datetime(2026, 12, 25, 15, 10)),
                patch("app.aggregator._trim_malloc"),
                patch.object(http_sources, "fetch_qq_5d_1m_result", new=next_day_mock),
            ):
                await agg.reconcile_with_tencent(days=1, auto_prune=False)
            self.assertEqual(next_day_mock.await_count, 3)

    async def test_53_partial_throttle_stages_unfinalized_and_fastpath_rejects_unhealthy_day(self) -> None:
        from app.aggregator import is_day_partition_healthy

        with tempfile.TemporaryDirectory() as tmp:
            st = ParquetStorage(Path(tmp))
            agg = IntradayAggregator()
            healthy_syms = [f"60{i:04d}.SH" for i in range(1300)] + [f"00{i:04d}.SZ" for i in range(2700)] + [f"92{i:04d}.BJ" for i in range(200)]
            st.write_day_1m("2026-12-23", _make_sample_bars("2026-12-23", healthy_syms), finalize=True, auto_prune=False)

            # 1) 限流缺 180 只 SH: 剩 4020 (>=4000) 且 SH=1120 (>=1000)，但 1120 < 1300 * 0.98 = 1274
            throttled = set(healthy_syms[180:])
            with (
                patch("app.aggregator.storage", st),
                patch("app.aggregator._MIN_FINALIZE_ROWS", 7000),
                patch("app.aggregator._MIN_BARS_PER_FULL_SYMBOL", 2),
                patch("app.aggregator.registry.all_symbols", return_value=healthy_syms),
                patch("app.aggregator._bj_now", return_value=datetime(2026, 12, 24, 15, 10)),
                patch("app.aggregator._trim_malloc"),
                patch.object(http_sources, "fetch_qq_5d_1m_result", new=AsyncMock(side_effect=lambda s: (_make_sample_bars("2026-12-24", [s]), True) if s in throttled else ([], False))),
            ):
                res1 = await agg.reconcile_with_tencent(days=1, auto_prune=False)
                self.assertEqual(res1["written"], {})
                self.assertIn("2026-12-24", res1["skipped"])
                # 必须已暂存未封账，且不得提前盖 finalized 章
                self.assertFalse(st.is_day_finalized("2026-12-24"))
                self.assertTrue((st._daily_dir / "2026-12-24.parquet").exists())
                self.assertFalse(is_day_partition_healthy("2026-12-24", store=st))

            # 快路径必须拒绝返回未健康日
            with (
                patch("app.router_service.storage", st),
                patch.object(http_sources, "fetch_recent_trading_days", new=AsyncMock(return_value=["2026-12-23", "2026-12-24"])),
            ):
                fast = await router_service._try_local_1m_fastpath(
                    healthy_syms[:200], "2026-12-24 09:30:00", "2026-12-24 15:00:00", "2026-12-24", datetime(2026, 12, 24, 15, 12), is_bulk=True
                )
                self.assertIsNone(fast)

            # 2) 下轮仅补回缺失的 180 只 SH，必须与暂存数据取并集并成功封账
            missing_only = set(healthy_syms[:180])
            with (
                patch("app.aggregator.storage", st),
                patch("app.aggregator._MIN_FINALIZE_ROWS", 7000),
                patch("app.aggregator._MIN_BARS_PER_FULL_SYMBOL", 2),
                patch("app.aggregator.registry.all_symbols", return_value=healthy_syms),
                patch("app.aggregator._bj_now", return_value=datetime(2026, 12, 24, 15, 20)),
                patch("app.aggregator._trim_malloc"),
                patch.object(http_sources, "fetch_qq_5d_1m_result", new=AsyncMock(side_effect=lambda s: (_make_sample_bars("2026-12-24", [s]), True) if s in missing_only else ([], False))),
            ):
                res2 = await agg.reconcile_with_tencent(days=1, auto_prune=False)
                self.assertEqual(res2["written"].get("2026-12-24"), 8400)
                self.assertTrue(st.is_day_finalized("2026-12-24"))
                self.assertTrue(is_day_partition_healthy("2026-12-24", store=st))

    async def test_54_http_sources_real_response_parsing_errors_and_business_codes(self) -> None:
        import httpx

        req = httpx.Request("GET", "https://example.test")
        # 1) 腾讯 5 日 1m: HTTP 500 与 code!=0 必须返回 ok=False
        resp_500 = httpx.Response(500, text="server error", request=req)
        with (
            patch.object(http_sources._client, "get", new=AsyncMock(return_value=resp_500)),
            patch("app.providers.http_sources.asyncio.sleep", new=AsyncMock()),
        ):
            bars, ok = await http_sources.fetch_qq_5d_1m_result("000001.SZ")
        self.assertEqual(bars, [])
        self.assertFalse(ok)

        resp_bad_code = httpx.Response(200, json={"code": -1, "msg": "rate limited", "data": {}}, request=req)
        with patch.object(http_sources._client, "get", new=AsyncMock(return_value=resp_bad_code)):
            bars, ok = await http_sources.fetch_qq_5d_1m_result("000001.SZ")
        self.assertEqual(bars, [])
        self.assertFalse(ok)

        # 2) 新浪 JSONP: null 为确认空 (ok=True)，乱码报文为失败 (ok=False)
        resp_null = httpx.Response(200, text="null", request=req)
        with patch.object(http_sources._client, "get", new=AsyncMock(return_value=resp_null)):
            bars, ok = await http_sources.fetch_sina_kline_result("000001.SZ", "5m")
        self.assertEqual(bars, [])
        self.assertTrue(ok)

        resp_garbage = httpx.Response(200, text="<html>blocked</html>", request=req)
        with patch.object(http_sources._client, "get", new=AsyncMock(return_value=resp_garbage)):
            bars, ok = await http_sources.fetch_sina_kline_result("000001.SZ", "5m")
        self.assertEqual(bars, [])
        self.assertFalse(ok)

        # 3) 东财 1m rc!=0 必须返回 ok=False
        with patch.object(http_sources, "_get_eastmoney_json", new=AsyncMock(return_value={"rc": 100, "data": None})):
            bars, ok = await http_sources.fetch_eastmoney_1m_recent_result("000001.SZ", ndays=1)
        self.assertEqual(bars, [])
        self.assertFalse(ok)

        # 4) 五档半零畸形档位 (bp>0, bv==0) 必须丢弃，合法 [0.0, 0] 必须保留
        parts = [""] * 40
        parts[1], parts[2], parts[3], parts[4], parts[5], parts[6] = "测试", "000001", "10.00", "9.90", "9.95", "100"
        parts[9], parts[10] = "10.00", "50"
        parts[11], parts[12] = "9.99", "0"  # 畸形半零档位
        parts[19], parts[20] = "0.00", "0"  # 涨停合法全零档位
        parts[30] = "20261224150000"
        parts[33], parts[34], parts[35] = "10.05", "9.90", "10.00/100/100000"
        rec = _parse_qq_quote_line("sz000001", "~".join(parts), {"sz000001": "000001.SZ"})
        assert rec is not None
        self.assertEqual(rec["bids"], [[10.0, 50]])
        self.assertEqual(rec["asks"], [[0.0, 0]])

    async def test_55_holiday_intraday_handle_daily_short_circuits_and_1m_em_timeout_no_neg_cache(self) -> None:
        # 1) 周三节假日 10:30 日历新鲜且不含今日时，handle_daily 必须 0 外网短路
        old_stale = http_sources._cal_stale
        try:
            http_sources._cal_stale = False
            now_holiday = datetime(2026, 10, 1, 10, 30)  # 国庆周四盘中时段
            with (
                patch("app.router_service.datetime") as mock_dt,
                patch.object(http_sources, "fetch_recent_trading_days", new=AsyncMock(return_value=["2026-09-29", "2026-09-30"])),
                patch.object(http_sources, "fetch_qq_daily_result", new=AsyncMock(return_value=([], True))) as mock_hist,
                patch("app.router_service.aggregator.refresh_full_quotes_once", new=AsyncMock(return_value=[])) as mock_snap,
            ):
                mock_dt.now.return_value = now_holiday.replace(tzinfo=_BJ)
                mock_dt.strptime = datetime.strptime
                mock_dt.fromtimestamp = datetime.fromtimestamp
                rows = await router_service.handle_daily({
                    "symbols": ["000001.SZ"],
                    "start_time": "2026-10-01",
                    "end_time": "2026-10-01",
                })
            self.assertEqual(rows, [])
            mock_hist.assert_not_awaited()
            mock_snap.assert_not_awaited()
        finally:
            http_sources._cal_stale = old_stale

        # 2) 1m 单股路径：腾讯返回 ([], True) 后东财超时 ([], False)，不得写入负缓存
        backup = dict(router_service._EMPTY_CACHE)
        try:
            router_service._EMPTY_CACHE.clear()
            with tempfile.TemporaryDirectory() as tmp:
                st = ParquetStorage(Path(tmp))
                with (
                    patch("app.router_service.storage", st),
                    patch.object(http_sources, "fetch_qq_5d_1m_result", new=AsyncMock(return_value=([], True))),
                    patch.object(http_sources, "fetch_eastmoney_1m_recent_result", new=AsyncMock(return_value=([], False))),
                    patch.object(http_sources, "fetch_qq_intraday_1m", new=AsyncMock(return_value=[])),
                ):
                    out = await router_service._fetch_single_symbol_minute(
                        "920999.BJ", datetime(2026, 12, 23, 0, 0), datetime(2026, 12, 23, 23, 59), "stock", "1m"
                    )
                self.assertEqual(out, [])
                self.assertEqual(len(router_service._EMPTY_CACHE), 0)
        finally:
            router_service._EMPTY_CACHE.clear()
            router_service._EMPTY_CACHE.update(backup)

    async def test_56_loop_fail_streak_backoff_and_finalized_pid_tmp_cleanup(self) -> None:
        from fastapi import HTTPException
        from app.main import _validate_symbols_limit

        # 1) finalized_days.tmp.<pid>.part 启动自动清理
        with tempfile.TemporaryDirectory() as tmp:
            st = ParquetStorage(Path(tmp))
            pid_tmp = st._meta_dir / "finalized_days.tmp.99999.part"
            pid_tmp.write_text("[]", encoding="utf-8")
            ParquetStorage(Path(tmp))
            self.assertFalse(pid_tmp.exists())

            # 2) _loop 当 written={} 且存在未健康分区时必须递增 _reconcile_fail_streak（不得清零）
            agg = IntradayAggregator()
            agg._running = True

            async def _stop_sleep(_sec: float) -> None:
                agg._running = False

            with (
                patch("app.aggregator.storage", st),
                patch("app.aggregator._bj_now", return_value=datetime(2026, 12, 24, 15, 20)),
                patch("app.aggregator.registry.refresh_if_needed"),
                patch("app.aggregator.registry.all_symbols", return_value=["600519.SH", "000001.SZ", "920220.BJ"]),
                patch("app.aggregator.asyncio.sleep", side_effect=_stop_sleep),
                patch.object(http_sources, "fetch_recent_trading_days", new=AsyncMock(return_value=["2026-12-24"])),
                patch.object(agg, "reconcile_with_tencent", new=AsyncMock(return_value={"status": "ok", "written": {}, "skipped": {}})),
            ):
                await agg._loop()
            self.assertEqual(agg._reconcile_fail_streak, 1)

        # 3) /tsp/* symbols 上限校验拦截超限请求
        _validate_symbols_limit({"symbols": ["000001.SZ"] * 10000})
        with self.assertRaises(HTTPException) as ctx:
            _validate_symbols_limit({"symbols": ["000001.SZ"] * 10001})
        self.assertEqual(ctx.exception.status_code, 400)


if __name__ == "__main__":
    unittest.main()
