"""多源路由、本地快路径、快照日 K、负缓存与并发锁回归测试。"""
from __future__ import annotations

from helpers import (
    BJ,
    isolated_calendar_state,
    isolated_empty_cache,
    make_daily_quotes,
    make_sample_bars,
    relaxed_finalize_thresholds,
    temp_storage,
)

import asyncio
import unittest
from datetime import datetime
from unittest.mock import AsyncMock, patch

from app import router_service
from app.providers.http_sources import http_sources


class RouterSyncTests(unittest.TestCase):
    """同步快照有效期与负缓存边界测试。"""

    def test_quote_cache_invalidates_across_cutoffs_and_calendar_day(self) -> None:
        cases = [
            ("pre_close_vs_post_150005", datetime(2026, 12, 11, 14, 59, 40), datetime(2026, 12, 11, 15, 0, 10), 60.0, False),
            ("post_150005_valid", datetime(2026, 12, 11, 15, 0, 6), datetime(2026, 12, 11, 15, 0, 10), 60.0, True),
            ("cross_day_invalid", datetime(2026, 12, 10, 15, 0, 6), datetime(2026, 12, 11, 15, 0, 10), 999999.0, False),
            ("cross_150000_invalid", datetime(2026, 12, 11, 14, 59, 58), datetime(2026, 12, 11, 15, 0, 2), 60.0, False),
            ("cross_150005_invalid", datetime(2026, 12, 11, 15, 0, 2), datetime(2026, 12, 11, 15, 0, 6), 60.0, False),
        ]
        for name, cache_dt, now_dt, max_age, expected in cases:
            with self.subTest(case=name), patch("app.router_service.time.time", return_value=now_dt.replace(tzinfo=BJ).timestamp()):
                self.assertIs(
                    router_service._is_quote_cache_valid(cache_dt.replace(tzinfo=BJ).timestamp(), now_dt, max_age),
                    expected,
                )

    def test_neg_cache_is_bounded_and_isolated_by_day(self) -> None:
        with isolated_empty_cache():
            for i in range(router_service._EMPTY_CACHE_MAX_SIZE + 100):
                router_service._mark_neg_cached(f"{i:06d}.SZ", "1m")
            self.assertLessEqual(len(router_service._EMPTY_CACHE), router_service._EMPTY_CACHE_MAX_SIZE)

        with isolated_empty_cache():
            router_service._mark_neg_cached("000001.SZ", "1m", day_str="2026-12-11")
            self.assertTrue(router_service._is_neg_cached("000001.SZ", "1m", day_str="2026-12-11"))
            self.assertFalse(router_service._is_neg_cached("000001.SZ", "1m", day_str="2026-12-12"))


class RouterAsyncTests(unittest.IsolatedAsyncioTestCase):
    """异步分钟线/日 K 路由与并发锁测试。"""

    async def test_fastpath_skips_holidays_and_caps_over_5_days_offline(self) -> None:
        with temp_storage() as st:
            st.write_day_1m("2026-09-30", make_sample_bars("2026-09-30", ["000001.SZ"]), finalize=True, auto_prune=False)
            st.write_day_1m("2026-10-09", make_sample_bars("2026-10-09", ["000001.SZ"]), finalize=True, auto_prune=False)
            with (
                patch("app.router_service.storage", st),
                patch("app.router_service.aggregator.has_memory_coverage", return_value=False),
                relaxed_finalize_thresholds(symbols=1, rows=2, sh=0, sz=1, bj=0),
                patch("app.aggregator.registry.all_symbols", return_value=[]),
                patch.object(http_sources, "fetch_recent_trading_days", new=AsyncMock(return_value=["2026-09-30", "2026-10-09"])),
            ):
                rows = await router_service._try_local_1m_fastpath(
                    ["000001.SZ"], "2026-09-30 15:00:00", "2026-10-09 15:00:00", "2026-10-09", datetime(2026, 10, 9, 16, 0), is_bulk=True
                )
            assert rows is not None
            self.assertEqual([r["datetime"] for r in rows], ["2026-09-30 15:00:00", "2026-10-09 09:31:00", "2026-10-09 15:00:00"])

        with temp_storage() as st:
            recent = ["2026-12-07", "2026-12-08", "2026-12-09", "2026-12-10", "2026-12-11"]
            for d in recent:
                st.write_day_1m(d, make_sample_bars(d, ["000001.SZ"]), finalize=True, auto_prune=False)
            with (
                patch("app.router_service.storage", st),
                patch("app.router_service.aggregator.has_memory_coverage", return_value=False),
                relaxed_finalize_thresholds(symbols=1, rows=2, sh=0, sz=1, bj=0),
                patch("app.aggregator.registry.all_symbols", return_value=[]),
                patch.object(http_sources, "fetch_recent_trading_days", new=AsyncMock(return_value=recent)),
            ):
                rows = await router_service._try_local_1m_fastpath(
                    ["000001.SZ"], "2026-11-25 15:00:00", "2026-12-13 11:00:00", "2026-12-13", datetime(2026, 12, 13, 11, 0), is_bulk=True
                )
            assert rows is not None
            self.assertEqual(len(rows), 10)

    async def test_single_stock_today_1m_falls_back_and_preserves_tencent_bars(self) -> None:
        with temp_storage() as st:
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
                patch("app.router_service._bj_now", return_value=datetime(2026, 12, 15, 13, 36)),
                patch("app.router_service.aggregator.has_intraday_coverage", return_value=False),
                patch("app.router_service.aggregator.has_memory_coverage", return_value=False),
                patch("app.router_service.aggregator.get_today_bars", return_value=mem_only_pm),
                patch.object(http_sources, "fetch_recent_trading_days", new=AsyncMock(return_value=["2026-12-14", "2026-12-15"])),
                patch.object(http_sources, "fetch_qq_intraday_1m", new=AsyncMock(return_value=qq_full_day)) as mock_qq,
            ):
                rows = await router_service.handle_minute({
                    "symbols": ["600467.SH"], "freq": "1m", "start_time": "2026-12-15 00:00:00", "end_time": "2026-12-15 15:00:00",
                })
            mock_qq.assert_awaited_once_with("600467.SH")
            self.assertEqual([r["datetime"] for r in rows], [
                "2026-12-15 09:31:00", "2026-12-15 13:01:00", "2026-12-15 13:35:00", "2026-12-15 13:36:00",
            ])
            bar_1301 = next(r for r in rows if r["datetime"] == "2026-12-15 13:01:00")
            self.assertEqual((bar_1301["close"], bar_1301["volume"]), (3.49, 43089.0))

        # 内存判定覆盖但该标的缺失（如维表缺北交所）也必须回退上游
        with temp_storage() as st:
            qq_bars = make_sample_bars("2026-12-23", ["920978.BJ"])
            with (
                patch("app.router_service.storage", st),
                patch("app.router_service._bj_now", return_value=datetime(2026, 12, 23, 15, 2)),
                patch("app.router_service.aggregator.has_intraday_coverage", return_value=True),
                patch("app.router_service.aggregator.has_memory_coverage", return_value=True),
                patch("app.router_service.aggregator.get_today_bars", return_value=[]),
                patch.object(http_sources, "fetch_recent_trading_days", new=AsyncMock(return_value=["2026-12-22", "2026-12-23"])),
                patch.object(http_sources, "fetch_qq_intraday_1m", new=AsyncMock(return_value=qq_bars)) as mock_qq,
            ):
                rows = await router_service.handle_minute({
                    "symbols": ["920978.BJ"], "freq": "1m", "start_time": "2026-12-23 00:00:00", "end_time": "2026-12-23 23:59:59",
                })
            mock_qq.assert_awaited_once_with("920978.BJ")
            self.assertEqual([r["datetime"] for r in rows], ["2026-12-23 09:31:00", "2026-12-23 15:00:00"])

    async def test_intraday_bulk_fastpath_uses_mem_when_continuous_only(self) -> None:
        with temp_storage() as st:
            st.write_day_1m("2026-12-14", make_sample_bars("2026-12-14", ["000001.SZ"]), finalize=True, auto_prune=False)
            today_bars = [
                {"symbol": "000001.SZ", "datetime": "2026-12-15 09:31:00", "open": 10.0, "high": 10.1, "low": 9.9, "close": 10.0, "volume": 100.0, "amount": 1000.0},
                {"symbol": "000001.SZ", "datetime": "2026-12-15 13:35:00", "open": 10.1, "high": 10.2, "low": 10.0, "close": 10.15, "volume": 200.0, "amount": 2030.0},
            ]
            with (
                patch("app.router_service.storage", st),
                relaxed_finalize_thresholds(symbols=1, rows=2, sh=0, sz=1, bj=0),
                patch("app.aggregator.registry.all_symbols", return_value=[]),
                patch.object(http_sources, "fetch_recent_trading_days", new=AsyncMock(return_value=["2026-12-14", "2026-12-15"])),
                patch("app.router_service.aggregator.get_day_bars", return_value=today_bars),
            ):
                with patch("app.router_service.aggregator.has_intraday_coverage", return_value=True):
                    fast_rows = await router_service._try_local_1m_fastpath(
                        ["000001.SZ"], "2026-12-14 15:00:00", "2026-12-15 13:35:00", "2026-12-15", datetime(2026, 12, 15, 13, 35), is_bulk=True
                    )
                assert fast_rows is not None
                self.assertEqual([r["datetime"] for r in fast_rows], ["2026-12-14 15:00:00", "2026-12-15 09:31:00", "2026-12-15 13:35:00"])

                with patch("app.router_service.aggregator.has_intraday_coverage", return_value=False):
                    self.assertIsNone(await router_service._try_local_1m_fastpath(
                        ["000001.SZ"], "2026-12-14 15:00:00", "2026-12-15 13:35:00", "2026-12-15", datetime(2026, 12, 15, 13, 35), is_bulk=True
                    ))

    async def test_single_symbol_not_short_circuited_by_missing_day_or_bj_gap(self) -> None:
        with temp_storage() as st:
            st.write_day_1m("2026-12-18", make_sample_bars("2026-12-18", ["000001.SZ"]), finalize=True, auto_prune=False)
            now_sat = datetime(2026, 12, 19, 10, 0)
            em_bars = make_sample_bars("2026-12-18", ["920220.BJ"])
            with (
                patch("app.router_service.storage", st),
                patch("app.router_service._bj_now", return_value=now_sat),
                relaxed_finalize_thresholds(symbols=1, rows=2, sh=0, sz=1, bj=0),
                patch("app.aggregator.registry.all_symbols", return_value=[]),
                patch.object(http_sources, "fetch_recent_trading_days", new=AsyncMock(return_value=["2026-12-18"])),
                patch.object(http_sources, "fetch_qq_5d_1m_result", new=AsyncMock(return_value=([], True))),
                patch.object(http_sources, "fetch_eastmoney_1m_recent_result", new=AsyncMock(return_value=(em_bars, True))) as mock_em,
            ):
                rows = await router_service.handle_minute({
                    "symbols": ["920220.BJ"], "freq": "1m", "start_time": "2026-12-18 00:00:00", "end_time": "2026-12-18 23:59:59",
                })
                self.assertEqual([r["datetime"] for r in rows], ["2026-12-18 09:31:00", "2026-12-18 15:00:00"])
                mock_em.assert_awaited_once()

                mock_em.reset_mock()
                self.assertEqual(await router_service.handle_minute({
                    "symbols": ["920220.BJ"], "freq": "1m", "start_time": "2026-12-19 00:00:00", "end_time": "2026-12-19 23:59:59",
                }), [])
                mock_em.assert_not_awaited()

                fast_bulk = await router_service._try_local_1m_fastpath(
                    ["920220.BJ", "000001.SZ"], "2026-12-18 00:00:00", "2026-12-18 23:59:59", "2026-12-19", now_sat, is_bulk=True
                )
                assert fast_bulk is not None
                self.assertEqual({r["symbol"] for r in fast_bulk}, {"000001.SZ"})

        with temp_storage() as st:
            st.write_day_1m("2026-12-18", make_sample_bars("2026-12-18", ["000001.SZ", "920978.BJ"]), finalize=True, auto_prune=False)
            st.write_day_1m("2026-12-21", make_sample_bars("2026-12-21", ["000001.SZ"]), finalize=True, auto_prune=False)
            with (
                patch("app.router_service.storage", st),
                relaxed_finalize_thresholds(symbols=1, rows=2, sh=0, sz=1, bj=0),
                patch("app.aggregator.registry.all_symbols", return_value=[]),
                patch.object(http_sources, "fetch_recent_trading_days", new=AsyncMock(return_value=["2026-12-18", "2026-12-21"])),
            ):
                self.assertIsNone(await router_service._try_local_1m_fastpath(
                    ["920978.BJ"], "2026-12-18 00:00:00", "2026-12-21 23:59:59", "2026-12-22", datetime(2026, 12, 22, 10, 0), is_bulk=False
                ))
                res_bulk = await router_service._try_local_1m_fastpath(
                    ["920978.BJ", "000001.SZ"], "2026-12-18 00:00:00", "2026-12-21 23:59:59", "2026-12-22", datetime(2026, 12, 22, 10, 0), is_bulk=True
                )
                assert res_bulk is not None
                self.assertEqual(len(res_bulk), 6)

    async def test_by_symbol_cache_rejects_partial_today_and_hits_closed_history(self) -> None:
        with temp_storage() as st:
            st.upsert_symbol_bars("920978.BJ", "stock", "1m", [{
                "symbol": "920978.BJ", "datetime": "2026-12-23 10:30:00",
                "open": 20.0, "high": 20.5, "low": 19.9, "close": 20.2, "volume": 100.0, "amount": 202000.0,
            }])
            now_after = datetime(2026, 12, 23, 15, 10)
            with (
                patch("app.router_service.storage", st),
                patch("app.router_service._bj_now", return_value=now_after),
                patch("app.router_service.aggregator.has_intraday_coverage", return_value=False),
                patch("app.router_service.aggregator.has_memory_coverage", return_value=False),
                patch("app.router_service.aggregator.has_full_day_coverage", return_value=False),
                patch("app.router_service.aggregator.get_today_bars", return_value=[]),
                patch.object(http_sources, "fetch_qq_intraday_1m", new=AsyncMock(return_value=make_sample_bars("2026-12-23", ["920978.BJ"]))) as mock_qq,
            ):
                rows = await router_service._fetch_single_symbol_minute(
                    "920978.BJ", datetime(2026, 12, 23, 0, 0, 0), datetime(2026, 12, 23, 23, 59, 59), "stock", "1m"
                )
            mock_qq.assert_awaited_once_with("920978.BJ")
            self.assertEqual(rows[-1]["datetime"], "2026-12-23 15:00:00")

            st.upsert_symbol_bars("920978.BJ", "stock", "1m", make_sample_bars("2026-12-22", ["920978.BJ"]))
            with (
                patch("app.router_service.storage", st),
                patch("app.router_service._bj_now", return_value=now_after),
                patch.object(http_sources, "fetch_qq_5d_1m_result", new=AsyncMock(return_value=([], True))) as mock_qq5,
            ):
                hist_rows = await router_service._fetch_single_symbol_minute(
                    "920978.BJ", datetime(2026, 12, 22, 0, 0, 0), datetime(2026, 12, 22, 23, 59, 59), "stock", "1m"
                )
            mock_qq5.assert_not_awaited()
            self.assertEqual([r["datetime"] for r in hist_rows], ["2026-12-22 09:31:00", "2026-12-22 15:00:00"])

    async def test_handle_full_minute_small_batch_all_hit_and_cold_start_empty(self) -> None:
        with temp_storage() as st:
            only_sz = make_sample_bars("2026-12-23", ["000001.SZ"])
            bj_bars = make_sample_bars("2026-12-23", ["920978.BJ"])

            async def _fake_single(sym, *_args, **_kwargs):
                return only_sz if sym == "000001.SZ" else bj_bars

            with (
                patch("app.router_service.storage", st),
                patch("app.router_service._bj_now", return_value=datetime(2026, 12, 23, 14, 0)),
                patch("app.router_service.aggregator.has_intraday_coverage", return_value=True),
                patch("app.router_service.aggregator.get_today_bars", return_value=only_sz),
                patch("app.router_service._fetch_single_symbol_minute", side_effect=_fake_single) as mock_single,
            ):
                rows = await router_service.handle_full_minute({"symbols": ["000001.SZ", "920978.BJ"]})
            self.assertEqual(mock_single.await_count, 2)
            self.assertEqual({r["symbol"] for r in rows}, {"000001.SZ", "920978.BJ"})

        with temp_storage() as st:
            st.write_day_1m("2026-12-23", make_sample_bars("2026-12-23", ["000001.SZ", "600519.SH"]), finalize=True, auto_prune=False)
            with (
                patch("app.router_service.storage", st),
                patch("app.router_service._bj_now", return_value=datetime(2026, 12, 24, 14, 0)),
                patch("app.router_service.aggregator.has_intraday_coverage", return_value=False),
                patch("app.router_service.aggregator.has_memory_coverage", return_value=False),
                patch("app.router_service.aggregator.get_today_bars", return_value=make_sample_bars("2026-12-24", ["000001.SZ"])),
            ):
                self.assertEqual(await router_service.handle_full_minute({"symbols": [f"{i:06d}.SZ" for i in range(10)]}), [])

    async def test_handle_daily_calendar_shortcuts_snapshot_guard_and_selective_heal(self) -> None:
        now_sun = datetime(2026, 12, 13, 11, 0)
        now_ts = now_sun.replace(tzinfo=BJ).timestamp()
        full_quotes = make_daily_quotes("2026-12-11", 3004)
        with (
            patch("app.router_service._bj_now", return_value=now_sun),
            patch.object(http_sources, "fetch_recent_trading_days", new=AsyncMock(return_value=["2026-12-10", "2026-12-11"])),
        ):
            self.assertEqual(await router_service.handle_daily({
                "symbols": ["000001.SZ"], "start_time": "2026-12-13", "end_time": "2026-12-13",
            }), [])

            with (
                patch("app.router_service.aggregator.get_cached_quotes_with_ts", return_value=(full_quotes, now_ts - 5)),
                patch("app.router_service.time.time", return_value=now_ts),
            ):
                snap_rows = await router_service.handle_daily({
                    "symbols": ["000001.SZ"], "start_time": "2026-12-11", "end_time": "2026-12-13",
                })
            self.assertEqual(len(snap_rows), 1)
            self.assertEqual(snap_rows[0]["date"], "2026-12-11")

            with (
                patch("app.router_service.aggregator.get_cached_quotes_with_ts", return_value=(full_quotes[:200], now_ts - 5)),
                patch("app.router_service.aggregator.refresh_full_quotes_once", new=AsyncMock(return_value=full_quotes[:200])),
                patch("app.router_service.time.time", return_value=now_ts),
                patch.object(
                    http_sources, "fetch_qq_daily_result",
                    new=AsyncMock(return_value=([{"symbol": "000001.SZ", "date": "2026-12-11", "open": 10.0, "high": 10.5, "low": 9.8, "close": 10.2, "volume": 1000.0, "amount": 1020000.0}], True)),
                ) as mock_hist,
            ):
                fallback_rows = await router_service.handle_daily({
                    "symbols": ["000001.SZ"], "start_time": "2026-12-11", "end_time": "2026-12-13",
                })
            mock_hist.assert_awaited_once()
            self.assertEqual(len(fallback_rows), 1)

        # 定向补拉漏抓标的，不重拉已在 qmap 的停牌股
        now_after = datetime(2026, 12, 23, 15, 30)
        after_ts = now_after.replace(tzinfo=BJ).timestamp()
        quotes_with_susp = make_daily_quotes("2026-12-23", 3000, ts_ms=int(after_ts * 1000))
        quotes_with_susp.append({
            "symbol": "000999.SZ", "trade_date": "2026-12-23", "open": 0.0, "high": 0.0, "low": 0.0,
            "last_price": 5.0, "volume": 0.0, "amount": 0.0, "timestamp": int(after_ts * 1000),
        })
        healed_bj = [{
            "symbol": "920978.BJ", "trade_date": "2026-12-23", "open": 20.01, "high": 22.18, "low": 19.92,
            "last_price": 21.44, "volume": 81100.0, "amount": 170000000.0, "timestamp": int(after_ts * 1000),
        }]
        with (
            patch("app.router_service._bj_now", return_value=now_after),
            patch("app.router_service.time.time", return_value=after_ts),
            patch("app.router_service.aggregator.get_cached_quotes_with_ts", return_value=(quotes_with_susp, after_ts)),
            patch.object(http_sources, "fetch_recent_trading_days", new=AsyncMock(return_value=["2026-12-22", "2026-12-23"])),
            patch.object(http_sources, "fetch_qq_quotes_batch", new=AsyncMock(return_value=healed_bj)) as mock_batch,
        ):
            rows = await router_service.handle_daily({
                "symbols": ["000001.SZ", "000999.SZ", "920978.BJ"], "start_time": "2026-12-23", "end_time": "2026-12-23",
            })
        mock_batch.assert_awaited_once()
        self.assertEqual(mock_batch.await_args.args[0], ["920978.BJ"])
        self.assertEqual({r["symbol"] for r in rows}, {"000001.SZ", "920978.BJ"})

        # 周中节假日盘中新鲜日历 0 外网短路
        with isolated_calendar_state():
            http_sources._cal_stale = False
            with (
                patch("app.router_service._bj_now", return_value=datetime(2026, 10, 1, 10, 30)),
                patch.object(http_sources, "fetch_recent_trading_days", new=AsyncMock(return_value=["2026-09-29", "2026-09-30"])),
                patch.object(http_sources, "fetch_qq_daily_result", new=AsyncMock(return_value=([], True))) as mock_hist,
                patch("app.router_service.aggregator.refresh_full_quotes_once", new=AsyncMock(return_value=[])) as mock_snap,
            ):
                rows = await router_service.handle_daily({
                    "symbols": ["000001.SZ"], "start_time": "2026-10-01", "end_time": "2026-10-01",
                })
            self.assertEqual(rows, [])
            mock_hist.assert_not_awaited()
            mock_snap.assert_not_awaited()

        # 日历过期不误短路真实交易日
        with isolated_calendar_state():
            http_sources._cal_days = ["2026-12-22", "2026-12-23"]
            http_sources._cal_ts = 0.0
            http_sources._cal_bj_date = ""
            http_sources._cal_stale = False
            http_sources._cal_last_fail_ts = 0.0
            expected = [{"symbol": "000001.SZ", "date": "2026-12-24", "open": 10.0, "high": 10.2, "low": 9.9, "close": 10.1, "volume": 100.0, "amount": 1000.0}]
            with (
                patch("app.router_service._bj_now", return_value=datetime(2026, 12, 24, 21, 0)),
                patch.object(http_sources, "fetch_qq_5d_1m_result", new=AsyncMock(return_value=([], True))),
                patch.object(http_sources, "fetch_qq_daily_result", new=AsyncMock(return_value=(expected, True))) as hist_mock,
            ):
                rows = await router_service.handle_daily({
                    "symbols": ["000001.SZ"], "start_time": "2026-12-24T00:00:00", "end_time": "2026-12-24T00:00:00",
                })
            self.assertTrue(http_sources.cal_is_stale)
            self.assertEqual(hist_mock.await_count, 1)
            self.assertEqual(len(rows), 1)

    async def test_outages_never_poison_neg_cache_across_daily_5m_and_1m(self) -> None:
        now_sun = datetime(2026, 12, 13, 11, 0)
        syms = [f"00000{i}.SZ" for i in range(1, 8)]
        with isolated_empty_cache():
            with (
                patch("app.router_service._bj_now", return_value=now_sun),
                patch.object(http_sources, "fetch_recent_trading_days", new=AsyncMock(return_value=["2026-12-10", "2026-12-11"])),
                patch.object(http_sources, "fetch_qq_daily_result", new=AsyncMock(return_value=([], False))),
            ):
                self.assertEqual(await router_service.handle_daily({"symbols": syms, "start_time": "2026-12-08", "end_time": "2026-12-09"}), [])
            self.assertEqual(len(router_service._EMPTY_CACHE), 0)

            with (
                patch("app.router_service._bj_now", return_value=now_sun),
                patch.object(http_sources, "fetch_recent_trading_days", new=AsyncMock(return_value=["2026-12-10", "2026-12-11"])),
                patch.object(http_sources, "fetch_qq_daily_result", new=AsyncMock(return_value=([], True))),
            ):
                await router_service.handle_daily({"symbols": syms, "start_time": "2026-12-08", "end_time": "2026-12-09"})
            self.assertEqual(len(router_service._EMPTY_CACHE), len(syms))

        with isolated_empty_cache(), temp_storage() as st:
            with (
                patch("app.router_service.storage", st),
                patch.object(http_sources, "fetch_sina_kline_result", new=AsyncMock(return_value=([], False))),
                patch.object(http_sources, "fetch_eastmoney_kline_result", new=AsyncMock(return_value=([], False))),
                patch.object(http_sources, "fetch_qq_mkline_result", new=AsyncMock(return_value=([], False))),
            ):
                self.assertEqual(await router_service._fetch_single_symbol_minute(
                    "600519.SH", datetime(2026, 12, 20), datetime(2026, 12, 24, 15, 0), "stock", "5m"
                ), [])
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

        with isolated_empty_cache(), temp_storage() as st:
            with (
                patch("app.router_service.storage", st),
                patch.object(http_sources, "fetch_qq_5d_1m_result", new=AsyncMock(return_value=([], True))),
                patch.object(http_sources, "fetch_eastmoney_1m_recent_result", new=AsyncMock(return_value=([], False))),
                patch.object(http_sources, "fetch_qq_intraday_1m", new=AsyncMock(return_value=[])),
            ):
                self.assertEqual(await router_service._fetch_single_symbol_minute(
                    "920999.BJ", datetime(2026, 12, 23, 0, 0), datetime(2026, 12, 23, 23, 59), "stock", "1m"
                ), [])
            self.assertEqual(len(router_service._EMPTY_CACHE), 0)

    async def test_daily_quote_lock_releases_on_task_cancel(self) -> None:
        now_sun = datetime(2026, 12, 13, 11, 0)
        now_ts = now_sun.replace(tzinfo=BJ).timestamp()
        full_quotes = make_daily_quotes("2026-12-11", 3004, ts_ms=int(now_ts * 1000))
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
            patch("app.router_service._bj_now", return_value=now_sun),
            patch.object(http_sources, "fetch_recent_trading_days", new=AsyncMock(return_value=["2026-12-10", "2026-12-11"])),
            patch("app.router_service.aggregator.get_cached_quotes_with_ts", return_value=(None, 0.0)),
            patch("app.router_service.aggregator.refresh_full_quotes_once", side_effect=_fake_refresh),
            patch("app.router_service.time.time", return_value=now_ts),
        ):
            t1 = asyncio.create_task(router_service.handle_daily({
                "symbols": ["000001.SZ"], "start_time": "2026-12-11", "end_time": "2026-12-13",
            }))
            await entered.wait()
            t1.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await t1

            self.assertFalse(router_service._DAILY_QUOTE_LOCK.locked())
            rows = await asyncio.wait_for(
                router_service.handle_daily({"symbols": ["000001.SZ"], "start_time": "2026-12-11", "end_time": "2026-12-13"}),
                timeout=2.0,
            )
            self.assertEqual(len(rows), 1)


if __name__ == "__main__":
    unittest.main()
