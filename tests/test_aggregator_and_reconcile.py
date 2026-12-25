"""盘中聚合、完整度门禁、盘后校准自愈与回填脚本回归测试。"""
from __future__ import annotations

from helpers import BJ, make_sample_bars, relaxed_finalize_thresholds, temp_storage  # noqa: E402

import unittest
from datetime import datetime
from unittest.mock import AsyncMock, patch

import polars as pl

from app import router_service
from app.aggregator import (
    IntradayAggregator,
    check_day_1m_completeness,
    finalizable_trading_days,
    is_day_partition_healthy,
)
from app.providers.http_sources import http_sources
from app.storage import ParquetStorage
from scripts import backfill_history


def _ingest_at(agg: IntradayAggregator, dt: datetime, quote: dict) -> None:
    ts_ms = int(dt.replace(tzinfo=BJ).timestamp() * 1000)
    with patch("app.aggregator._bj_now", return_value=dt), patch("app.aggregator.time.time", return_value=ts_ms / 1000.0):
        agg.ingest_quotes([{**quote, "timestamp": ts_ms}])


class AggregatorSyncTests(unittest.TestCase):
    """同步聚合规则与完整度门禁测试。"""

    def test_finalizable_trading_days_blocks_intraday_today(self) -> None:
        days = ["2026-12-10", "2026-12-11"]
        cases = [
            (datetime(2026, 12, 11, 11, 30), ["2026-12-10"]),
            (datetime(2026, 12, 11, 15, 5), ["2026-12-10"]),
            (datetime(2026, 12, 11, 15, 6), ["2026-12-10", "2026-12-11"]),
            (datetime(2026, 12, 13, 10, 0), ["2026-12-10", "2026-12-11"]),
        ]
        for now, expected in cases:
            with self.subTest(now=now):
                self.assertEqual(finalizable_trading_days(days, now), expected)

    def test_ingest_quotes_cold_start_resume_and_volume_regression(self) -> None:
        agg = IntradayAggregator()
        _ingest_at(agg, datetime(2026, 12, 11, 10, 30, 0), {"symbol": "000001.SZ", "last_price": 12.1, "volume": 500000.0, "amount": 6e8})
        self.assertEqual(agg._bars, {})
        self.assertEqual(agg._slots_seen, set())

        _ingest_at(agg, datetime(2026, 12, 11, 10, 30, 10), {"symbol": "000001.SZ", "last_price": 12.12, "volume": 500120.0, "amount": 600145440.0})
        bars = agg.get_day_bars("2026-12-11", ["000001.SZ"])
        self.assertEqual(len(bars), 1)
        self.assertEqual(bars[0]["volume"], 120.0)

        # 盘中休眠 120s 恢复：跳过增量尖峰
        _ingest_at(agg, datetime(2026, 12, 11, 10, 32, 10), {"symbol": "000001.SZ", "last_price": 12.20, "volume": 800000.0, "amount": 9.6e8})
        self.assertEqual(len(agg.get_day_bars("2026-12-11", ["000001.SZ"])), 1)

        _ingest_at(agg, datetime(2026, 12, 11, 10, 32, 20), {"symbol": "000001.SZ", "last_price": 12.21, "volume": 800050.0, "amount": 960061050.0})
        bars = agg.get_day_bars("2026-12-11", ["000001.SZ"])
        self.assertEqual(len(bars), 2)
        self.assertEqual(bars[-1]["volume"], 50.0)

        # 累计量倒退不虚增总成交量
        agg_reg = IntradayAggregator()
        for hh, mm, ss, vol in ((9, 40, 0, 1000.0), (9, 40, 10, 1010.0), (9, 40, 20, 990.0), (9, 40, 30, 1020.0)):
            _ingest_at(agg_reg, datetime(2026, 12, 24, hh, mm, ss), {"symbol": "000001.SZ", "last_price": 10.0, "volume": vol, "amount": vol * 1000.0})
        self.assertEqual(sum(b["volume"] for b in agg_reg._bars["000001.SZ"].values()), 20.0)

    def test_ingest_quotes_off_hours_keeps_existing_bars(self) -> None:
        agg = IntradayAggregator()
        agg._day = "2026-12-11"
        agg._bars = {"000001.SZ": {"2026-12-11 09:31:00": {"symbol": "000001.SZ", "datetime": "2026-12-11 09:31:00"}}}
        _ingest_at(agg, datetime(2026, 12, 13, 10, 50, 0), {"symbol": "000001.SZ", "last_price": 12.0, "volume": 100.0, "amount": 1200.0})
        self.assertEqual(agg._day, "2026-12-11")
        self.assertIn("000001.SZ", agg._bars)

    def test_completeness_gate_rejects_half_day_clock_jump_missing_market_and_close_majority(self) -> None:
        half_bars = [
            {"symbol": f"{i:06d}.SZ", "datetime": "2026-12-11 15:00:00" if m == 199 else "2026-12-11 10:00:00"}
            for i in range(4000) for m in range(200)
        ]
        ok_half, meta_half = check_day_1m_completeness("2026-12-11", half_bars)
        self.assertFalse(ok_half)
        self.assertEqual(meta_half["full_symbols"], 0)

        pre_close_bars = [
            {"symbol": f"{i:06d}.SZ", "datetime": "2026-12-11 14:59:00"}
            for i in range(4000) for _ in range(240)
        ]
        ok_pre, meta_pre = check_day_1m_completeness("2026-12-11", pre_close_bars)
        self.assertFalse(ok_pre)
        self.assertFalse(meta_pre["has_close_bar"])

        tri_syms = (
            [f"60{i:04d}.SH" for i in range(1800)]
            + [f"{i:06d}.SZ" for i in range(2000)]
            + [f"92{i:04d}.BJ" for i in range(200)]
        )
        full_bars = [
            {"symbol": sym, "datetime": "2026-12-11 15:00:00" if m == 239 else "2026-12-11 09:31:00"}
            for sym in tri_syms for m in range(240)
        ]
        ok_full, meta_full = check_day_1m_completeness("2026-12-11", full_bars)
        self.assertTrue(ok_full)
        self.assertEqual(meta_full["full_symbols"], 4000)
        self.assertEqual(meta_full["exchanges"], {"SH": 1800, "SZ": 2000, "BJ": 200})

        sz_only_bars = [
            {"symbol": f"{i:06d}.SZ", "datetime": "2026-12-11 15:00:00" if m == 239 else "2026-12-11 09:31:00"}
            for i in range(4000) for m in range(240)
        ]
        ok_sz_only, meta_sz_only = check_day_1m_completeness("2026-12-11", sz_only_bars)
        self.assertFalse(ok_sz_only)
        self.assertEqual(meta_sz_only["exchanges"], {"SH": 0, "SZ": 4000, "BJ": 0})

        # 仅 1 只标的带 15:00 bar 其余缺失最后 5 分钟
        slots = [
            f"2026-12-23 {h:02d}:{m:02d}:00"
            for h, m in [(9, x) for x in range(31, 60)]
            + [(10, x) for x in range(60)]
            + [(11, x) for x in range(31)]
            + [(13, x) for x in range(1, 60)]
            + [(14, x) for x in range(60)]
        ][:235]
        df_syms = [f"60{i:04d}.SH" for i in range(1200)] + [f"00{i:04d}.SZ" for i in range(2700)] + [f"92{i:04d}.BJ" for i in range(200)]
        df_missing_close = pl.DataFrame({
            "symbol": [s for s in df_syms for _ in slots],
            "datetime": slots * len(df_syms),
        }).with_columns(*(pl.lit(10.0).alias(c) for c in ("open", "high", "low", "close", "volume", "amount")))
        df_missing_close = pl.concat([df_missing_close, pl.DataFrame({
            "symbol": ["000001.SH"], "datetime": ["2026-12-23 15:00:00"],
            "open": [10.0], "high": [10.0], "low": [10.0], "close": [10.0], "volume": [1.0], "amount": [10.0],
        })])
        ok_mc, meta_mc = check_day_1m_completeness("2026-12-23", df_missing_close)
        self.assertFalse(ok_mc)
        self.assertFalse(meta_mc["has_close_bar"])
        self.assertLess(meta_mc["close_ratio"], 0.01)

        # 仅 1 只标的凑满 240 slot 不应判定为全市场内存覆盖
        agg = IntradayAggregator()
        agg._day = "2026-12-11"
        agg._slots_seen = {f"slot-{i}" for i in range(240)}
        agg._bars = {"000001.SZ": {"2026-12-11 09:31:00": {}}}
        self.assertFalse(agg.has_memory_coverage("2026-12-11"))

    def test_completeness_dataframe_matches_dict_and_dynamic_baseline_health(self) -> None:
        bars_ok = make_sample_bars("2026-12-23", ["600519.SH", "000001.SZ", "920220.BJ"])
        df_ok = ParquetStorage._bars_to_df(bars_ok)
        with relaxed_finalize_thresholds(symbols=3, rows=6, bars_per_sym=2, sh=1, sz=1, bj=1):
            ok_df, meta_df = check_day_1m_completeness("2026-12-23", df_ok)
            ok_list, meta_list = check_day_1m_completeness("2026-12-23", bars_ok)
            self.assertTrue(ok_df)
            self.assertEqual(ok_df, ok_list)
            self.assertEqual(meta_df, meta_list)

            ok_nob, meta_nob = check_day_1m_completeness("2026-12-23", df_ok.filter(~pl.col("symbol").str.ends_with(".BJ")))
            self.assertFalse(ok_nob)
            self.assertEqual(meta_nob["exchanges"]["BJ"], 0)

            ok_early, meta_early = check_day_1m_completeness("2026-12-23", df_ok.filter(pl.col("datetime") < "2026-12-23 15:00:00"))
            self.assertFalse(ok_early)
            self.assertFalse(meta_early["has_close_bar"])

            ok_empty, meta_empty = check_day_1m_completeness("2026-12-23", pl.DataFrame())
            self.assertFalse(ok_empty)
            self.assertEqual(meta_empty["rows"], 0)

        ref = {"SH": 3512, "SZ": 4064, "BJ": 361, "total": 7937}
        reg = {"SH": 3739, "SZ": 4294, "BJ": 361, "total": 8394}
        with temp_storage() as st:
            with (
                patch.object(st, "is_day_finalized", return_value=True),
                patch.object(st, "day_exchange_counts", return_value={"SH": 3288, "SZ": 4063, "BJ": 361, "total": 7712}),
            ):
                self.assertFalse(is_day_partition_healthy("2026-12-22", ref_counts=ref, reg_counts=reg, store=st))
            with (
                patch.object(st, "is_day_finalized", return_value=True),
                patch.object(st, "day_exchange_counts", return_value={"SH": 3512, "SZ": 4064, "BJ": 361, "total": 7937}),
            ):
                self.assertTrue(is_day_partition_healthy("2026-12-23", ref_counts=ref, reg_counts=reg, store=st))

    def test_has_intraday_coverage_detects_missing_morning_and_midday_gaps(self) -> None:
        agg = IntradayAggregator()
        agg._day = "2026-12-15"
        agg._bars = {f"{i:06d}.SZ": {} for i in range(4000)}
        morning_slots = [f"2026-12-15 {9 + (31 + m) // 60:02d}:{(31 + m) % 60:02d}:00" for m in range(120)]
        afternoon_35 = [f"2026-12-15 13:{1 + m:02d}:00" for m in range(35)]

        agg._slots_seen = set(morning_slots + afternoon_35)
        self.assertTrue(agg.has_intraday_coverage("2026-12-15", datetime(2026, 12, 15, 13, 35)))

        agg._slots_seen = set(morning_slots)
        self.assertTrue(agg.has_intraday_coverage("2026-12-15", datetime(2026, 12, 15, 12, 15)))
        self.assertFalse(agg.has_intraday_coverage("2026-12-15", datetime(2026, 12, 15, 13, 15)))

        agg._slots_seen = set(afternoon_35)
        self.assertFalse(agg.has_intraday_coverage("2026-12-15", datetime(2026, 12, 15, 13, 35)))

        agg._slots_seen = set(morning_slots[:90] + afternoon_35)
        self.assertFalse(agg.has_intraday_coverage("2026-12-15", datetime(2026, 12, 15, 13, 35)))


class ReconcileAndBackfillAsyncTests(unittest.IsolatedAsyncioTestCase):
    """盘后校准、自愈、限流暂存、守护退避与回填脚本异步测试。"""

    async def test_reconcile_rejects_incomplete_and_finalizes_complete_with_release(self) -> None:
        with temp_storage() as st:
            agg = IntradayAggregator()
            partial_bars = make_sample_bars("2026-12-11", ["000001.SZ", "600519.SH"])
            with (
                patch("app.aggregator.storage", st),
                patch("app.aggregator.registry.all_symbols", return_value=["000001.SZ", "600519.SH"]),
                patch.object(http_sources, "fetch_qq_5d_1m_result", new=AsyncMock(return_value=(partial_bars, True))),
                patch("app.aggregator._bj_now", return_value=datetime(2026, 12, 13, 11, 0)),
            ):
                res = await agg.reconcile_with_tencent(days=5, auto_prune=False)
            self.assertEqual(res["written"], {})
            self.assertIn("2026-12-11", res["skipped"])
            self.assertFalse(st.is_day_finalized("2026-12-11"))

            agg._bars = {"000001.SZ": {"2026-12-11 09:31:00": {"symbol": "000001.SZ"}}}
            with (
                patch("app.aggregator.storage", st),
                relaxed_finalize_thresholds(),
                patch("app.aggregator.registry.all_symbols", return_value=["000001.SZ", "600519.SH"]),
                patch.object(
                    http_sources, "fetch_qq_5d_1m_result",
                    new=AsyncMock(side_effect=lambda s: (make_sample_bars("2026-12-11", [s]), True)),
                ),
                patch("app.aggregator._bj_now", return_value=datetime(2026, 12, 13, 11, 0)),
            ):
                res_ok = await agg.reconcile_with_tencent(days=5, auto_prune=False)
            self.assertEqual(res_ok["written"].get("2026-12-11"), 4)
            self.assertTrue(st.is_day_finalized("2026-12-11"))
            self.assertEqual(agg._bars, {})
            self.assertEqual(agg._day, "")

    async def test_lunch_break_and_reconcile_keep_morning_bars_until_finalized(self) -> None:
        with temp_storage() as st:
            agg = IntradayAggregator()
            agg._day = "2026-12-15"
            agg._bars = {"000001.SZ": {"2026-12-15 09:31:00": {"symbol": "000001.SZ", "datetime": "2026-12-15 09:31:00"}}}
            agg._slots_seen = {"2026-12-15 09:31:00"}

            with patch("app.aggregator.storage", st):
                self.assertFalse(agg.should_release_memory(datetime(2026, 12, 15, 11, 35)))
                self.assertFalse(agg.should_release_memory(datetime(2026, 12, 15, 15, 4)))

                with (
                    relaxed_finalize_thresholds(),
                    patch("app.aggregator.registry.all_symbols", return_value=["000001.SZ", "600519.SH"]),
                    patch.object(
                        http_sources, "fetch_qq_5d_1m_result",
                        new=AsyncMock(side_effect=lambda s: (make_sample_bars("2026-12-14", [s]), True)),
                    ),
                    patch("app.aggregator._bj_now", return_value=datetime(2026, 12, 15, 12, 0)),
                ):
                    res = await agg.reconcile_with_tencent(days=5, auto_prune=False)
                self.assertEqual(res["written"].get("2026-12-14"), 4)
                self.assertEqual(agg._day, "2026-12-15")
                self.assertIn("000001.SZ", agg._bars)

                self.assertFalse(agg.should_release_memory(datetime(2026, 12, 15, 15, 7)))
                st.write_day_1m("2026-12-15", make_sample_bars("2026-12-15", ["000001.SZ"]), finalize=True, auto_prune=False)
                self.assertTrue(agg.should_release_memory(datetime(2026, 12, 15, 15, 7)))
                self.assertTrue(agg._release_memory_if_safe(datetime(2026, 12, 15, 15, 7)))
                self.assertEqual(agg._bars, {})

    async def test_reconcile_skips_healthy_heals_bj_merges_existing_and_trims(self) -> None:
        with temp_storage() as st:
            agg = IntradayAggregator()
            syms = ["600519.SH", "000001.SZ", "920220.BJ"]
            st.write_day_1m("2026-12-22", make_sample_bars("2026-12-22", syms), finalize=True, auto_prune=False)
            st.write_day_1m("2026-12-23", make_sample_bars("2026-12-23", ["600519.SH", "000001.SZ"]), finalize=True, auto_prune=False)
            day1_path = st._daily_dir / "2026-12-22.parquet"
            day1_mtime_before = day1_path.stat().st_mtime_ns

            async def _fake_qq(sym: str) -> tuple[list[dict], bool]:
                return make_sample_bars("2026-12-22", [sym]) + make_sample_bars("2026-12-23", [sym]), True

            with (
                patch("app.aggregator.storage", st),
                patch("app.aggregator._RECONCILE_CHUNK_SIZE", 2),
                relaxed_finalize_thresholds(bj=1),
                patch("app.aggregator.registry.all_symbols", return_value=syms),
                patch("app.aggregator._bj_now", return_value=datetime(2026, 12, 24, 10, 0)),
                patch("app.aggregator._trim_malloc") as mock_trim,
                patch.object(http_sources, "fetch_qq_5d_1m_result", new=AsyncMock(side_effect=_fake_qq)) as qq_mock,
                patch.object(http_sources, "fetch_eastmoney_1m_recent_result", new=AsyncMock(return_value=([], True))) as em_mock,
            ):
                res = await agg.reconcile_with_tencent(days=5, auto_prune=False, force=False)

            self.assertEqual(res["written"], {"2026-12-23": 6})
            self.assertEqual(res["bj_symbols_ok"], 1)
            self.assertEqual(res["bj_symbols_total"], 1)
            self.assertEqual(qq_mock.await_count, 3)
            em_mock.assert_not_awaited()
            self.assertEqual(day1_path.stat().st_mtime_ns, day1_mtime_before)
            self.assertEqual(st.day_exchange_counts("2026-12-23"), {"SH": 1, "SZ": 1, "BJ": 1, "total": 3})
            self.assertGreaterEqual(mock_trim.call_count, 1)

        # 并集合并不丢超时 SZ 标的
        with temp_storage() as st:
            agg = IntradayAggregator()
            day = "2026-12-23"
            old_syms = [f"60{i:04d}.SH" for i in range(6)] + [f"00{i:04d}.SZ" for i in range(6)]
            st.write_day_1m(day, make_sample_bars(day, old_syms), finalize=True, auto_prune=False)
            new_syms = [f"60{i:04d}.SH" for i in range(6)] + [f"00{i:04d}.SZ" for i in range(2)] + ["920220.BJ"]

            with (
                patch("app.aggregator.storage", st),
                patch("app.aggregator.registry.all_symbols", return_value=old_syms + ["920220.BJ"]),
                relaxed_finalize_thresholds(symbols=8, rows=16, bars_per_sym=2, sh=1, sz=1, bj=1),
                patch("app.aggregator._bj_now", return_value=datetime(2026, 12, 24, 10, 0)),
                patch("app.aggregator._trim_malloc"),
                patch.object(
                    http_sources, "fetch_qq_5d_1m_result",
                    new=AsyncMock(side_effect=lambda s: (make_sample_bars(day, [s]) if s in new_syms else [], True)),
                ),
            ):
                res = await agg.reconcile_with_tencent(days=5, auto_prune=False)
            self.assertEqual(res["written"].get(day), 26)
            self.assertEqual({r["symbol"] for r in st.read_day_1m(day)}, set(old_syms) | {"920220.BJ"})

    async def test_reconcile_force_overrides_healthy_day_and_empty_skip(self) -> None:
        with temp_storage() as st:
            agg = IntradayAggregator()
            syms = ["600519.SH", "000001.SZ", "920220.BJ"]
            st.write_day_1m("2026-12-22", make_sample_bars("2026-12-22", syms), finalize=True, auto_prune=False)
            agg._reconcile_skip_day = "2026-12-24"
            agg._reconcile_empty_skip_until["920220.BJ"] = 9_999_999_999.0
            qq_mock = AsyncMock(side_effect=lambda s: (make_sample_bars("2026-12-22", [s]), True))

            with (
                patch("app.aggregator.storage", st),
                patch("app.aggregator.registry.all_symbols", return_value=syms),
                relaxed_finalize_thresholds(bj=1),
                patch("app.aggregator._bj_now", return_value=datetime(2026, 12, 24, 10, 0)),
                patch("app.aggregator._trim_malloc"),
                patch.object(http_sources, "fetch_qq_5d_1m_result", new=qq_mock),
            ):
                res = await agg.reconcile_with_tencent(days=5, auto_prune=False, force=True)

            self.assertEqual(res["status"], "ok")
            self.assertEqual(res["skipped_empty_syms"], 0)
            self.assertEqual(qq_mock.await_count, 3)
            self.assertEqual(res["written"].get("2026-12-22"), 6)

    async def test_corrupt_finalized_json_aborts_reconcile_before_upstream(self) -> None:
        with temp_storage() as st:
            st._finalized_path.write_text("", encoding="utf-8")
            agg = IntradayAggregator()
            qq_mock = AsyncMock(return_value=([], True))
            with (
                patch("app.aggregator.storage", st),
                patch("app.aggregator.registry.all_symbols", return_value=["600519.SH", "000001.SZ", "920220.BJ"]),
                patch("app.aggregator._trim_malloc"),
                patch.object(http_sources, "fetch_qq_5d_1m_result", new=qq_mock),
            ):
                with self.assertRaises(RuntimeError):
                    await agg.reconcile_with_tencent(days=5, auto_prune=False)
            self.assertEqual(qq_mock.await_count, 0)
            self.assertFalse(agg._reconciling)

    async def test_reconcile_network_outage_never_blacklists_and_skips_confirmed_empty_same_day(self) -> None:
        with temp_storage() as st:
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

            rec_mock = AsyncMock(side_effect=lambda s: (make_sample_bars("2026-12-24", [s]), True))
            with (
                patch("app.aggregator.storage", st),
                patch("app.aggregator.registry.all_symbols", return_value=syms3),
                relaxed_finalize_thresholds(bj=1),
                patch("app.aggregator._bj_now", return_value=datetime(2026, 12, 24, 15, 25)),
                patch("app.aggregator._trim_malloc"),
                patch.object(http_sources, "fetch_qq_5d_1m_result", new=rec_mock),
            ):
                res = await agg.reconcile_with_tencent(days=1, auto_prune=False)
            self.assertEqual(rec_mock.await_count, 3)
            self.assertEqual(res["written"].get("2026-12-24"), 6)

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

            next_day_mock = AsyncMock(side_effect=lambda s: (make_sample_bars("2026-12-25", [s]), True))
            with (
                patch("app.aggregator.storage", st),
                patch("app.aggregator.registry.all_symbols", return_value=syms3),
                patch("app.aggregator._bj_now", return_value=datetime(2026, 12, 25, 15, 10)),
                patch("app.aggregator._trim_malloc"),
                patch.object(http_sources, "fetch_qq_5d_1m_result", new=next_day_mock),
            ):
                await agg.reconcile_with_tencent(days=1, auto_prune=False)
            self.assertEqual(next_day_mock.await_count, 3)

    async def test_partial_throttle_stages_unfinalized_and_fastpath_rejects_it(self) -> None:
        with temp_storage() as st:
            agg = IntradayAggregator()
            healthy_syms = [f"60{i:04d}.SH" for i in range(1300)] + [f"00{i:04d}.SZ" for i in range(2700)] + [f"92{i:04d}.BJ" for i in range(200)]
            st.write_day_1m("2026-12-23", make_sample_bars("2026-12-23", healthy_syms), finalize=True, auto_prune=False)

            throttled = set(healthy_syms[180:])
            with (
                patch("app.aggregator.storage", st),
                patch("app.aggregator._MIN_FINALIZE_ROWS", 7000),
                patch("app.aggregator._MIN_BARS_PER_FULL_SYMBOL", 2),
                patch("app.aggregator.registry.all_symbols", return_value=healthy_syms),
                patch("app.aggregator._bj_now", return_value=datetime(2026, 12, 24, 15, 10)),
                patch("app.aggregator._trim_malloc"),
                patch.object(
                    http_sources, "fetch_qq_5d_1m_result",
                    new=AsyncMock(side_effect=lambda s: (make_sample_bars("2026-12-24", [s]), True) if s in throttled else ([], False)),
                ),
            ):
                res1 = await agg.reconcile_with_tencent(days=1, auto_prune=False)
                self.assertEqual(res1["written"], {})
                self.assertIn("2026-12-24", res1["skipped"])
                self.assertFalse(st.is_day_finalized("2026-12-24"))
                self.assertTrue((st._daily_dir / "2026-12-24.parquet").exists())
                self.assertFalse(is_day_partition_healthy("2026-12-24", store=st))

            with (
                patch("app.router_service.storage", st),
                patch("app.aggregator.registry.all_symbols", return_value=healthy_syms),
                patch.object(http_sources, "fetch_recent_trading_days", new=AsyncMock(return_value=["2026-12-23", "2026-12-24"])),
            ):
                fast = await router_service._try_local_1m_fastpath(
                    healthy_syms[:200], "2026-12-24 09:30:00", "2026-12-24 15:00:00", "2026-12-24", datetime(2026, 12, 24, 15, 12), is_bulk=True
                )
                self.assertIsNone(fast)

            missing_only = set(healthy_syms[:180])
            with (
                patch("app.aggregator.storage", st),
                patch("app.aggregator._MIN_FINALIZE_ROWS", 7000),
                patch("app.aggregator._MIN_BARS_PER_FULL_SYMBOL", 2),
                patch("app.aggregator.registry.all_symbols", return_value=healthy_syms),
                patch("app.aggregator._bj_now", return_value=datetime(2026, 12, 24, 15, 20)),
                patch("app.aggregator._trim_malloc"),
                patch.object(
                    http_sources, "fetch_qq_5d_1m_result",
                    new=AsyncMock(side_effect=lambda s: (make_sample_bars("2026-12-24", [s]), True) if s in missing_only else ([], False)),
                ),
            ):
                res2 = await agg.reconcile_with_tencent(days=1, auto_prune=False)
                self.assertEqual(res2["written"].get("2026-12-24"), 8400)
                self.assertTrue(st.is_day_finalized("2026-12-24"))
                self.assertTrue(is_day_partition_healthy("2026-12-24", store=st))

    async def test_loop_increments_fail_streak_when_partition_still_unhealthy(self) -> None:
        with temp_storage() as st:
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

    async def test_backfill_1m_respects_limit_isolation_and_completeness_gate(self) -> None:
        with temp_storage() as st:
            bars = make_sample_bars("2026-12-11", ["000001.SZ"])
            with (
                patch.object(backfill_history, "storage", st),
                patch("app.aggregator.storage", st),
                patch.object(backfill_history.registry, "all_symbols", return_value=["000001.SZ", "600519.SH"]),
                patch("app.aggregator.registry.all_symbols", return_value=["000001.SZ", "600519.SH"]),
                patch.object(backfill_history.http_sources, "fetch_qq_5d_1m_result", new=AsyncMock(return_value=(bars, True))),
                patch.object(backfill_history.http_sources, "close", new=AsyncMock()),
                patch.object(backfill_history, "_bj_now", return_value=datetime(2026, 12, 13, 11, 0)),
                patch("app.aggregator._bj_now", return_value=datetime(2026, 12, 13, 11, 0)),
            ):
                await backfill_history.run_backfill("1m", 5, 2, True, True, limit=1)
                self.assertFalse(st.is_day_finalized("2026-12-11"))
                self.assertFalse((st._daily_dir / "2026-12-11.parquet").exists())
                self.assertTrue((st._daily_dir / "2026-12-11.tmp.limit_test.part").exists())
                await backfill_history.run_backfill("1m", 5, 2, True, True, limit=0)
                self.assertFalse(st.is_day_finalized("2026-12-11"))

        with temp_storage() as st:
            day = "2026-12-23"
            full_syms = [f"{i:06d}.SZ" for i in range(20)]
            st.write_day_1m(day, make_sample_bars(day, full_syms), finalize=True, auto_prune=False)
            with (
                patch.object(backfill_history, "storage", st),
                patch.object(backfill_history.registry, "all_symbols", return_value=full_syms),
                patch.object(backfill_history.http_sources, "fetch_qq_5d_1m_result", new=AsyncMock(side_effect=lambda s: (make_sample_bars(day, [s]), True))),
                patch.object(backfill_history.http_sources, "close", new=AsyncMock()),
                patch.object(backfill_history, "_bj_now", return_value=datetime(2026, 12, 24, 11, 0)),
            ):
                await backfill_history.run_backfill("1m", 5, 2, True, True, limit=1)
            self.assertTrue(st.is_day_finalized(day))
            self.assertEqual(len(st.read_day_1m(day)), 40)
            self.assertTrue((st._daily_dir / f"{day}.tmp.limit_test.part").exists())


if __name__ == "__main__":
    unittest.main()
