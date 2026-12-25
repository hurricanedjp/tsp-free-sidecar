"""ParquetStorage 缓存、原子写入、损坏熔断与临时文件清理回归测试。"""
from __future__ import annotations

from helpers import make_sample_bars, temp_storage

import time
import unittest
from pathlib import Path
from unittest.mock import patch

from app.config import settings
from app.storage import ParquetStorage


class StorageTests(unittest.TestCase):
    """Parquet 分区与按标的缓存边界测试。"""

    def test_settings_isolated_from_real_cache_dir(self) -> None:
        self.assertNotEqual(settings.cache_dir, Path("/cache"))
        self.assertNotEqual(settings.tsp_data_dir, Path("/tsp_data"))

    def test_df_cache_hit_invalidation_max_days_and_ttl(self) -> None:
        with temp_storage() as st:
            bars = make_sample_bars("2026-12-11", ["000001.SZ", "600519.SH"])
            st.write_day_1m("2026-12-11", bars, finalize=True, auto_prune=False)
            self.assertNotIn("2026-12-11", st._df_cache)

            got = st.read_day_1m("2026-12-11", symbols=["000001.SZ"], start_s="2026-12-11 09:31:00", end_s="2026-12-11 10:00:00")
            self.assertEqual(len(got), 1)
            self.assertIn("2026-12-11", st._df_cache)

            st.write_day_1m("2026-12-11", bars, finalize=True, auto_prune=False)
            self.assertNotIn("2026-12-11", st._df_cache)

            for d in ("2026-12-09", "2026-12-10", "2026-12-11"):
                st.write_day_1m(d, make_sample_bars(d, ["000001.SZ"]), finalize=True, auto_prune=False)
                st.read_day_1m(d, ["000001.SZ"])
            self.assertLessEqual(len(st._df_cache), 2)

            now_t = time.time()
            with patch("app.storage.time.time", return_value=now_t + 130.0):
                removed = st.evict_expired_df_cache()
            self.assertGreaterEqual(removed, 1)
            self.assertEqual(len(st._df_cache), 0)

    def test_corrupt_finalized_days_json_not_overwritten(self) -> None:
        with temp_storage() as st:
            st.write_day_1m("2026-12-10", make_sample_bars("2026-12-10", ["000001.SZ"]), finalize=True, auto_prune=False)
            self.assertTrue(st.is_day_finalized("2026-12-10"))

            time.sleep(0.01)
            st._finalized_path.write_text("{ broken json", encoding="utf-8")

            self.assertFalse(st.is_day_finalized("2026-12-10"))
            backups = list(st._meta_dir.glob("finalized_days.json.corrupt.*"))
            self.assertEqual(len(backups), 1)

            with self.assertRaises(RuntimeError):
                st.write_day_1m("2026-12-11", make_sample_bars("2026-12-11", ["000001.SZ"]), finalize=True, auto_prune=False)
            self.assertEqual(st._finalized_path.read_text(encoding="utf-8"), "{ broken json")

    def test_day_exchange_counts_cache_invalidates_on_write_and_prune(self) -> None:
        with temp_storage() as st:
            self.assertIsNone(st.day_exchange_counts("2026-12-22"))

            st.write_day_1m("2026-12-22", make_sample_bars("2026-12-22", ["600519.SH", "000001.SZ"]), finalize=True, auto_prune=False)
            self.assertEqual(st.day_exchange_counts("2026-12-22"), {"SH": 1, "SZ": 1, "BJ": 0, "total": 2})

            st.write_day_1m("2026-12-22", make_sample_bars("2026-12-22", ["600519.SH", "000001.SZ", "920220.BJ"]), finalize=True, auto_prune=False)
            self.assertEqual(st.day_exchange_counts("2026-12-22"), {"SH": 1, "SZ": 1, "BJ": 1, "total": 3})

            st.write_day_1m("2026-12-23", make_sample_bars("2026-12-23", ["600519.SH"]), finalize=True, auto_prune=False)
            self.assertEqual(st.prune_full_minute_partitions(1), 1)
            self.assertIsNone(st.day_exchange_counts("2026-12-22"))
            self.assertEqual(st.day_exchange_counts("2026-12-23"), {"SH": 1, "SZ": 0, "BJ": 0, "total": 1})

    def test_unfinalized_write_refuses_to_overwrite_finalized_day(self) -> None:
        with temp_storage() as st:
            day = "2026-12-23"
            full_syms = [f"{i:06d}.SZ" for i in range(20)]
            st.write_day_1m(day, make_sample_bars(day, full_syms), finalize=True, auto_prune=False)
            cnt = st.write_day_1m(day, make_sample_bars(day, ["000001.SZ"]), finalize=False, auto_prune=False)
            self.assertEqual(cnt, 0)
            self.assertEqual(len(st.read_day_1m(day)), 40)

    def test_tmp_residue_cleanup_and_latest_day_ignores_non_date_files(self) -> None:
        with temp_storage() as st:
            st.write_day_1m("2026-12-23", make_sample_bars("2026-12-23", ["000001.SZ"]), finalize=True, auto_prune=False)
            residue = st._daily_dir / "2026-12-23.tmp.1.parquet"
            residue.write_bytes(b"PAR1-garbage")
            pid_tmp = st._meta_dir / "finalized_days.tmp.99999.part"
            pid_tmp.write_text("[]", encoding="utf-8")

            self.assertEqual(st.latest_day_str(), "2026-12-23")
            st2 = ParquetStorage(st._root)
            self.assertFalse(residue.exists())
            self.assertFalse(pid_tmp.exists())
            self.assertEqual(st2.latest_day_str(), "2026-12-23")

    def test_upsert_symbol_raises_on_corrupt_and_df_cache_checks_mtime(self) -> None:
        with temp_storage() as st:
            sym_path = st._symbol_path("600519.SH", "stock", "5m")
            sym_path.parent.mkdir(parents=True, exist_ok=True)
            sym_path.write_bytes(b"CORRUPT-DATA")
            with self.assertRaises(Exception):
                st.upsert_symbol_bars("600519.SH", "stock", "5m", make_sample_bars("2026-12-24", ["600519.SH"]))
            self.assertEqual(sym_path.read_bytes(), b"CORRUPT-DATA")

            st.write_day_1m("2026-12-24", make_sample_bars("2026-12-24", ["000001.SZ"]), finalize=True, auto_prune=False)
            self.assertEqual(len(st.read_day_1m("2026-12-24")), 2)
            time.sleep(0.02)
            ParquetStorage(st._root).write_day_1m(
                "2026-12-24", make_sample_bars("2026-12-24", ["000001.SZ", "600519.SH"]), finalize=True, auto_prune=False
            )
            self.assertEqual(len(st.read_day_1m("2026-12-24")), 4)


if __name__ == "__main__":
    unittest.main()
