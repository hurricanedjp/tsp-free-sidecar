"""代码标准化、上游报文解析、维表保护与服务入口契约测试。"""
from __future__ import annotations

from helpers import BJ, make_qq_quote_payload

import logging
import tempfile
import time
import unittest
from datetime import datetime
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import polars as pl
from fastapi import HTTPException
from starlette.responses import JSONResponse

from app import router_service
from app.main import _validate_symbols_limit
from app.providers.http_sources import (
    _parse_qq_day_bars,
    _parse_qq_quote_line,
    _parse_qq_timestamp,
    _safe_float,
    http_sources,
)
from app.providers.shares_sync import build_shares_dataframe, parse_eastmoney_equity_rows
from app.symbols import InstrumentRegistry, normalize_symbol


class ParserAndSymbolTests(unittest.TestCase):
    """纯同步解析、标准化与入口校验回归测试。"""

    def test_normalize_symbol_markets_and_b_shares(self) -> None:
        cases = [
            ("920001", "920001.BJ"),
            ("430047", "430047.BJ"),
            ("830799", "830799.BJ"),
            ("600519", "600519.SH"),
            ("510300", "510300.SH"),
            ("900901", "900901.SH"),
            ("000001", "000001.SZ"),
        ]
        for raw, expected in cases:
            with self.subTest(raw=raw):
                self.assertEqual(normalize_symbol(raw), expected)

    def test_depth5_parsing_preserves_limit_zero_and_drops_malformed_levels(self) -> None:
        payload = make_qq_quote_payload(
            "000001", "平安银行", "12.10", "11.00", "12.10", "100000", "20261211150000",
            # 买二为畸形半零档位 (bp>0, bv==0) 必须丢弃；卖一为涨停合法全零档位必须保留
            bids=(("12.10", "54321"), ("12.09", "1000"), ("12.08", "0")),
            asks=(("0.00", "0"),),
            high="12.10", low="12.00", slash35="12.10/100000/121000000",
        )
        rec = _parse_qq_quote_line("sz000001", payload, {"sz000001": "000001.SZ"})
        self.assertIsNotNone(rec)
        assert rec is not None
        self.assertEqual(rec["bids"], [[12.10, 54321], [12.09, 1000]])
        self.assertIsInstance(rec["bids"][0][1], int)
        self.assertEqual(rec["asks"], [[0.0, 0]])
        self.assertIsInstance(rec["asks"][0][1], int)
        self.assertIsNotNone(rec["timestamp"])

    def test_parse_qq_timestamp_uses_beijing_tz(self) -> None:
        ts_ms = _parse_qq_timestamp("20261211150000")
        expected = int(datetime(2026, 12, 11, 15, 0, 0, tzinfo=BJ).timestamp() * 1000)
        self.assertEqual(ts_ms, expected)

    def test_safe_float_rejects_non_finite_for_json_response(self) -> None:
        for bad in ("nan", "inf", "-inf"):
            with self.subTest(raw=bad):
                self.assertIsNone(_safe_float(bad))
        self.assertEqual(_safe_float("12.34"), 12.34)
        JSONResponse({"val": _safe_float("nan")})

    def test_httpx_logger_level_and_symbols_limit(self) -> None:
        import app.main  # noqa: F401
        self.assertEqual(logging.getLogger("httpx").level, logging.WARNING)
        self.assertEqual(logging.getLogger("httpcore").level, logging.WARNING)
        _validate_symbols_limit({"symbols": ["000001.SZ"] * 10000})
        with self.assertRaises(HTTPException) as ctx:
            _validate_symbols_limit({"symbols": ["000001.SZ"] * 10001})
        self.assertEqual(ctx.exception.status_code, 400)

    def test_qq_day_bars_handles_3col_bj_and_4col_sh_sz(self) -> None:
        bj_bars = _parse_qq_day_bars("920220.BJ", "20261222", [
            "0930 53.09 136",
            "0931 53.40 534",
            "0932 53.62 802",
            "1300 52.50 15000",
            "1500 51.81 21298",
        ])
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

        sz_bars = _parse_qq_day_bars("000001.SZ", "20261222", [
            "0930 11.70 100 117000",
            "0931 11.75 300 352000",
            "0932 11.80 500 588000",
        ])
        self.assertEqual([b["amount"] for b in sz_bars], [352000.0, 236000.0])

    def test_eastmoney_equity_shares_parser_schema_and_no_lookahead(self) -> None:
        raw = [
            {
                "SECUCODE": "601318.SH",
                "END_DATE": "2025-09-03 00:00:00",
                "NOTICE_DATE": "2025-09-03 00:00:00",
                "TOTAL_SHARES": 18107641995,
                "UNLIMITED_SHARES": 18107641995,
                "LISTED_A_SHARES": 10660065083,
            },
            {
                "SECUCODE": "000001.SZ",
                "END_DATE": "2026-06-30 00:00:00",
                "NOTICE_DATE": "2026-08-15 00:00:00",
                "TOTAL_SHARES": 19405918198,
                "UNLIMITED_SHARES": 19405684991,
                "LISTED_A_SHARES": 19405684991,
            },
            {
                "SECUCODE": "920220.BJ",
                "END_DATE": "2026-06-29 00:00:00",
                "NOTICE_DATE": "2026-06-24 00:00:00",
                "TOTAL_SHARES": 66206262,
                "UNLIMITED_SHARES": 20735837,
                "LISTED_A_SHARES": 20735837,
            },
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

    def test_registry_preserves_exchange_on_shrink_and_cold_start_recovery(self) -> None:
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

            _write_inst(inst_dir / "instruments.parquet", sh_stocks + sz_stocks + bj_stocks)
            _write_inst(etf_dir / "instruments_etf.parquet", etfs_sh + etfs_sz)
            _write_inst(idx_dir / "instruments_index.parquet", idxs_sh + idxs_sz)

            reg = InstrumentRegistry(tsp_data_dir=tsp_dir, cache_dir=cache_dir)
            reg.refresh_if_needed()
            self.assertEqual(len(reg._stocks), len(sh_stocks) + len(sz_stocks) + len(bj_stocks))

            time.sleep(0.02)
            _write_inst(inst_dir / "instruments.parquet", sh_stocks + sz_stocks)
            _write_inst(etf_dir / "instruments_etf.parquet", etfs_sh)
            _write_inst(idx_dir / "instruments_index.parquet", idxs_sz)
            reg.refresh_if_needed()
            self.assertEqual(sum(1 for s in reg._stocks if s.endswith(".BJ")), 150)
            self.assertEqual(sum(1 for s in reg._etfs if s.endswith(".SZ")), 30)
            self.assertEqual(sum(1 for s in reg._indices if s.endswith(".SH")), 30)

            pl.DataFrame({"symbol": bj_stocks + etfs_sh[:5] + idxs_sh[:5]}).write_parquet(daily_dir / "part.parquet")
            reg_cold = InstrumentRegistry(tsp_data_dir=tsp_dir, cache_dir=cache_dir)
            reg_cold.refresh_if_needed()
            self.assertEqual(sum(1 for s in reg_cold._stocks if s.endswith(".BJ")), 150)
            self.assertFalse(any(s in reg_cold._stocks for s in etfs_sh[:5]))
            self.assertFalse(any(s in reg_cold._stocks for s in idxs_sh[:5]))
            self.assertEqual(reg_cold.infer_asset_type("920001.BJ"), "stock")


class HttpSourcesAndDepth5AsyncTests(unittest.IsolatedAsyncioTestCase):
    """异步 HTTP 报文解析与 depth5 适配回归测试（全 Mock 零外网）。"""

    async def test_handle_depth5_outputs_timestamp_and_keeps_limit_zero(self) -> None:
        payload = make_qq_quote_payload(
            "510300", "测试ETF", "4.00", "3.95", "3.98", "1000", "20261224145900",
            bids=(("4.00", "200"),),
            asks=(("0.00", "0"),),
            high="4.02", low="3.96", slash35="4.00/1000/400000",
        )
        rec = _parse_qq_quote_line("sh510300", payload, {"sh510300": "510300.SH"})
        assert rec is not None
        with patch.object(http_sources, "fetch_qq_quotes_batch", new=AsyncMock(return_value=[rec])):
            rows = await router_service.handle_depth5({"symbols": ["510300.SH"]})
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["timestamp"], _parse_qq_timestamp("20261224145900"))
        self.assertEqual(rows[0]["bids"], [[4.0, 200]])
        self.assertEqual(rows[0]["asks"], [[0.0, 0]])

    async def test_fetch_qq_daily_result_partial_segment_failure_returns_not_ok(self) -> None:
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

    async def test_eastmoney_1m_filters_auction_bars_to_trading_hours(self) -> None:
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
            bars, ok = await http_sources.fetch_eastmoney_1m_recent_result("920220.BJ", ndays=1)
        self.assertTrue(ok)
        self.assertEqual([b["datetime"] for b in bars], [
            "2026-12-18 09:31:00",
            "2026-12-18 11:30:00",
            "2026-12-18 13:01:00",
            "2026-12-18 15:00:00",
        ])

    async def test_http_sources_distinguish_errors_and_business_codes(self) -> None:
        req = httpx.Request("GET", "https://example.test")
        cases = [
            ("qq_500", http_sources.fetch_qq_5d_1m_result, httpx.Response(500, text="server error", request=req), False),
            ("qq_bad_code", http_sources.fetch_qq_5d_1m_result, httpx.Response(200, json={"code": -1, "msg": "rate limited", "data": {}}, request=req), False),
            ("sina_null", lambda s: http_sources.fetch_sina_kline_result(s, "5m"), httpx.Response(200, text="null", request=req), True),
            ("sina_garbage", lambda s: http_sources.fetch_sina_kline_result(s, "5m"), httpx.Response(200, text="<html>blocked</html>", request=req), False),
        ]
        for name, fn, resp, expected_ok in cases:
            with (
                self.subTest(case=name),
                patch.object(http_sources._client, "get", new=AsyncMock(return_value=resp)),
                patch("app.providers.http_sources.asyncio.sleep", new=AsyncMock()),
            ):
                bars, ok = await fn("000001.SZ")
                self.assertEqual(bars, [])
                self.assertIs(ok, expected_ok)

        with patch.object(http_sources, "_get_eastmoney_json", new=AsyncMock(return_value={"rc": 100, "data": None})):
            bars, ok = await http_sources.fetch_eastmoney_1m_recent_result("000001.SZ", ndays=1)
        self.assertEqual(bars, [])
        self.assertFalse(ok)


if __name__ == "__main__":
    unittest.main()
