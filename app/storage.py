"""Parquet 本地缓存与按日封账存储管理（严格去重 + 原子写入 + 防膨胀清理）。"""
from __future__ import annotations

import json
import logging
import os
import re
import threading
import time
from datetime import datetime
from pathlib import Path

import polars as pl

from app.config import settings
from app.symbols import normalize_symbol

logger = logging.getLogger(__name__)

_DATE_FILE_RE = re.compile(r"^(\d{4}-\d{2}-\d{2})\.parquet$")
_DF_CACHE_TTL_SEC = 120.0
_DF_CACHE_MAX_DAYS = 2

_SCHEMA = {
    "symbol": pl.String,
    "datetime": pl.String,
    "open": pl.Float64,
    "high": pl.Float64,
    "low": pl.Float64,
    "close": pl.Float64,
    "volume": pl.Float64,
    "amount": pl.Float64,
}


class ParquetStorage:
    """按日全市场 1m 分区与按标的缓存管理。"""

    def __init__(self, cache_dir: Path | None = None) -> None:
        self._root = cache_dir or settings.cache_dir
        self._daily_dir = self._root / "parquet" / "1m"
        self._symbol_dir = self._root / "parquet" / "by_symbol"
        self._meta_dir = self._root / "meta"
        self._finalized_path = self._meta_dir / "finalized_days.json"
        self._lock = threading.Lock()
        self._finalized_cache: set[str] | None = None
        self._finalized_mtime_ns: int | None = None
        self._df_cache: dict[str, tuple[pl.DataFrame, float, int]] = {}
        self._day_ex_counts_cache: dict[str, tuple[int, dict[str, int]]] = {}
        self._daily_dir.mkdir(parents=True, exist_ok=True)
        self._symbol_dir.mkdir(parents=True, exist_ok=True)
        self._meta_dir.mkdir(parents=True, exist_ok=True)
        self._cleanup_tmp_files()

    def _cleanup_tmp_files(self) -> int:
        removed = 0
        for root_dir in (self._daily_dir, self._symbol_dir, self._meta_dir):
            if not root_dir.exists():
                continue
            for tmp_file in root_dir.rglob("*.tmp.*"):
                if not tmp_file.is_file():
                    continue
                try:
                    tmp_file.unlink()
                    removed += 1
                except OSError as exc:
                    logger.warning("清理残留临时文件 %s 失败: %s", tmp_file, exc)
        if removed:
            logger.info("已清理残留临时文件: %d 个", removed)
        return removed

    def _evict_expired_df_cache_locked(self, now_ts: float | None = None) -> int:
        now_t = time.time() if now_ts is None else now_ts
        expired = [k for k, (_, ts, _) in self._df_cache.items() if (now_t - ts) > _DF_CACHE_TTL_SEC]
        for k in expired:
            self._df_cache.pop(k, None)
        removed = len(expired)
        while len(self._df_cache) > _DF_CACHE_MAX_DAYS:
            oldest_k = min(self._df_cache, key=lambda k: self._df_cache[k][1])
            self._df_cache.pop(oldest_k, None)
            removed += 1
        return removed

    def evict_expired_df_cache(self) -> int:
        with self._lock:
            return self._evict_expired_df_cache_locked()

    def _get_day_df(self, day_str: str) -> pl.DataFrame | None:
        target = self._daily_dir / f"{day_str}.parquet"
        if not target.exists():
            with self._lock:
                self._df_cache.pop(day_str, None)
            return None
        try:
            st_mtime_ns = target.stat().st_mtime_ns
        except OSError as exc:
            logger.warning("读取日分区 %s 元信息失败: %s", target, exc)
            return None
        now_ts = time.time()
        with self._lock:
            self._evict_expired_df_cache_locked(now_ts)
            hit = self._df_cache.get(day_str)
            if hit is not None and hit[2] == st_mtime_ns:
                df, _, _ = hit
                self._df_cache[day_str] = (df, now_ts, st_mtime_ns)
                return df
            if hit is not None:
                self._df_cache.pop(day_str, None)
        try:
            df = pl.read_parquet(target)
        except Exception as exc:  # noqa: BLE001
            logger.warning("读取日分区 %s 失败: %s", target, exc)
            return None
        with self._lock:
            try:
                cur_mtime_ns = target.stat().st_mtime_ns
            except OSError:
                cur_mtime_ns = st_mtime_ns
            if cur_mtime_ns == st_mtime_ns:
                self._df_cache[day_str] = (df, time.time(), cur_mtime_ns)
                self._evict_expired_df_cache_locked()
        return df

    def _backup_corrupt_finalized(self, st_mtime_ns: int) -> Path:
        backup = self._finalized_path.with_name(f"finalized_days.json.corrupt.{st_mtime_ns}")
        if not backup.exists() and self._finalized_path.exists():
            try:
                backup.write_bytes(self._finalized_path.read_bytes())
            except OSError as exc:
                logger.warning("备份损坏 finalized_days.json 失败: %s", exc)
        return backup

    def _load_finalized(self, *, strict: bool = False) -> set[str]:
        if not self._finalized_path.exists():
            self._finalized_cache = set()
            self._finalized_mtime_ns = None
            return set()
        try:
            st_mtime_ns = self._finalized_path.stat().st_mtime_ns
        except OSError as exc:
            self._finalized_cache = None
            self._finalized_mtime_ns = None
            if strict:
                raise RuntimeError(f"读取 finalized_days.json 元信息失败，拒绝覆写: {exc}") from exc
            logger.error("读取 finalized_days.json 元信息失败: %s", exc)
            return set()

        if self._finalized_cache is not None and self._finalized_mtime_ns == st_mtime_ns:
            return set(self._finalized_cache)

        try:
            data = json.loads(self._finalized_path.read_text(encoding="utf-8"))
            if not isinstance(data, list):
                raise ValueError(f"期望 JSON list，实际为 {type(data).__name__}")
            self._finalized_cache = {str(x) for x in data}
            self._finalized_mtime_ns = st_mtime_ns
            return set(self._finalized_cache)
        except Exception as exc:  # noqa: BLE001
            self._finalized_cache = None
            self._finalized_mtime_ns = None
            backup = self._backup_corrupt_finalized(st_mtime_ns)
            if strict:
                raise RuntimeError(f"finalized_days.json 损坏，已备份至 {backup.name} 并拒绝覆写: {exc}") from exc
            logger.error("finalized_days.json 损坏（已备份至 %s）: %s", backup.name, exc)
            return set()

    def _save_finalized(self, days: set[str]) -> None:
        tmp = self._finalized_path.with_name(f"finalized_days.tmp.{os.getpid()}.part")
        payload = json.dumps(sorted(days), indent=2)
        with tmp.open("w", encoding="utf-8") as f:
            f.write(payload)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, self._finalized_path)
        self._finalized_cache = set(days)
        try:
            self._finalized_mtime_ns = self._finalized_path.stat().st_mtime_ns
        except OSError:
            self._finalized_mtime_ns = None

    def ensure_finalized_readable(self) -> set[str]:
        with self._lock:
            return self._load_finalized(strict=True)

    def is_day_finalized(self, day_str: str) -> bool:
        with self._lock:
            return day_str in self._load_finalized(strict=False) and (self._daily_dir / f"{day_str}.parquet").exists()

    def mark_day_finalized(self, day_str: str) -> None:
        with self._lock:
            days = self._load_finalized(strict=True)
            days.add(day_str)
            self._save_finalized(days)

    @staticmethod
    def _bars_to_df(bars: list[dict] | pl.DataFrame) -> pl.DataFrame:
        if isinstance(bars, pl.DataFrame):
            if bars.is_empty():
                return pl.DataFrame(schema=_SCHEMA)
            df = bars.select([pl.col(k).cast(v, strict=False) for k, v in _SCHEMA.items()])
        else:
            if not bars:
                return pl.DataFrame(schema=_SCHEMA)
            df = pl.DataFrame(bars, schema=_SCHEMA)
        return (
            df.filter(pl.col("symbol").is_not_null() & pl.col("datetime").is_not_null())
            .unique(subset=["symbol", "datetime"], keep="last")
            .sort(["symbol", "datetime"])
        )

    @staticmethod
    def _write_atomic(df: pl.DataFrame, target: Path) -> None:
        target.parent.mkdir(parents=True, exist_ok=True)
        tmp = target.with_name(f"{target.stem}.tmp.{os.getpid()}.part")
        with tmp.open("wb") as f:
            df.write_parquet(f, compression="zstd")
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, target)

    def read_day_df_raw(self, day_str: str) -> pl.DataFrame | None:
        target = self._daily_dir / f"{day_str}.parquet"
        if not target.exists():
            return None
        try:
            return pl.read_parquet(target)
        except Exception as exc:  # noqa: BLE001
            logger.warning("读取原始日分区 %s 失败: %s", target, exc)
            return None

    def write_day_1m(
        self,
        day_str: str,
        bars: list[dict] | pl.DataFrame,
        finalize: bool = True,
        auto_prune: bool = True,
        merge_existing: bool = True,
    ) -> int:
        """原子写当日全市场 1m 分区；默认按 (symbol, datetime) 与旧分区取并集避免丢标的。"""
        new_df = self._bars_to_df(bars)
        if new_df.is_empty():
            return 0
        target = self._daily_dir / f"{day_str}.parquet"
        with self._lock:
            if finalize:
                self._load_finalized(strict=True)
            elif target.exists() and day_str in self._load_finalized(strict=False):
                logger.warning("拒绝以未封账模式覆盖已封账日分区: %s", day_str)
                return 0

            final_df = new_df
            if merge_existing and target.exists():
                try:
                    old_df = pl.read_parquet(target)
                    if not old_df.is_empty():
                        final_df = self._bars_to_df(pl.concat([old_df, new_df], how="vertical_relaxed"))
                except Exception as exc:  # noqa: BLE001
                    logger.warning("读取旧日分区 %s 合并失败，改用新数据写入: %s", target, exc)

            self._write_atomic(final_df, target)
            self._df_cache.pop(day_str, None)
            self._day_ex_counts_cache.pop(day_str, None)
            if finalize:
                # 写入后重新加载再合并保存，避免跨进程并发封账丢更新
                days = self._load_finalized(strict=True)
                days.add(day_str)
                self._save_finalized(days)
        if auto_prune:
            self.prune_full_minute_partitions(settings.full_minute_retention_days)
        return final_df.height

    def day_exchange_counts(self, day_str: str) -> dict[str, int] | None:
        """仅读 symbol 单列统计指定日分区的三市场唯一标的数（按 mtime 缓存）。"""
        target = self._daily_dir / f"{day_str}.parquet"
        if not target.exists():
            with self._lock:
                self._day_ex_counts_cache.pop(day_str, None)
            return None
        try:
            st_mtime_ns = target.stat().st_mtime_ns
        except OSError as exc:
            logger.warning("读取日分区 %s 元信息失败: %s", target, exc)
            return None
        with self._lock:
            hit = self._day_ex_counts_cache.get(day_str)
            if hit is not None and hit[0] == st_mtime_ns:
                return dict(hit[1])
        try:
            syms = pl.read_parquet(target, columns=["symbol"]).unique()
            total = syms.height
            sh_cnt = syms.filter(pl.col("symbol").str.ends_with(".SH")).height
            sz_cnt = syms.filter(pl.col("symbol").str.ends_with(".SZ")).height
            bj_cnt = syms.filter(pl.col("symbol").str.ends_with(".BJ")).height
            counts = {"SH": sh_cnt, "SZ": sz_cnt, "BJ": bj_cnt, "total": total}
        except Exception as exc:  # noqa: BLE001
            logger.warning("统计日分区 %s 三市场标的数失败: %s", target, exc)
            return None
        with self._lock:
            self._day_ex_counts_cache[day_str] = (st_mtime_ns, counts)
        return dict(counts)

    def read_day_1m(
        self,
        day_str: str,
        symbols: list[str] | None = None,
        start_s: str | None = None,
        end_s: str | None = None,
    ) -> list[dict]:
        df = self._get_day_df(day_str)
        if df is None or df.is_empty():
            return []
        try:
            cond = pl.lit(True)
            if symbols:
                norm_set = [normalize_symbol(s) for s in symbols]
                cond = cond & pl.col("symbol").is_in(norm_set)
            if start_s:
                cond = cond & (pl.col("datetime") >= start_s)
            if end_s:
                cond = cond & (pl.col("datetime") <= end_s)
            return df.filter(cond).to_dicts()
        except Exception as exc:  # noqa: BLE001
            logger.warning("过滤日分区 %s 失败: %s", day_str, exc)
            return []

    def reference_exchange_counts(self) -> dict[str, int]:
        """汇总已封账日分区中各市场/总计标的数最大值作为相对健康基线。"""
        with self._lock:
            finalized = sorted(self._load_finalized(strict=False))
        ref = {"SH": 0, "SZ": 0, "BJ": 0, "total": 0}
        for d in finalized:
            counts = self.day_exchange_counts(d)
            if not counts:
                continue
            for k in ref:
                if counts[k] > ref[k]:
                    ref[k] = counts[k]
        return ref

    def latest_day_str(self) -> str | None:
        files = sorted(f for f in self._daily_dir.glob("*.parquet") if _DATE_FILE_RE.match(f.name))
        if not files:
            return None
        m = _DATE_FILE_RE.match(files[-1].name)
        return m.group(1) if m else None

    def prune_full_minute_partitions(self, retention_days: int) -> int:
        """保留最近 N 个交易日全市场分区，0 表示永久保留。"""
        if retention_days <= 0:
            return 0
        files = sorted(f for f in self._daily_dir.glob("*.parquet") if _DATE_FILE_RE.match(f.name))
        if len(files) <= retention_days:
            return 0
        to_remove = files[: len(files) - retention_days]
        removed = 0
        with self._lock:
            days = self._load_finalized(strict=True)
            for f in to_remove:
                m = _DATE_FILE_RE.match(f.name)
                try:
                    f.unlink()
                    removed += 1
                    if m:
                        day_key = m.group(1)
                        days.discard(day_key)
                        self._df_cache.pop(day_key, None)
                        self._day_ex_counts_cache.pop(day_key, None)
                except OSError as exc:
                    logger.warning("清理旧日分区 %s 失败: %s", f, exc)
            if removed:
                self._save_finalized(days)
        return removed

    def _symbol_path(self, symbol: str, asset_type: str, freq: str) -> Path:
        safe_sym = normalize_symbol(symbol).replace(".", "_")
        return self._symbol_dir / freq / f"{asset_type}_{safe_sym}.parquet"

    def read_symbol_bars(
        self,
        symbol: str,
        asset_type: str,
        freq: str,
        start_time: datetime | None = None,
        end_time: datetime | None = None,
    ) -> list[dict]:
        path = self._symbol_path(symbol, asset_type, freq)
        if not path.exists():
            return []
        try:
            lf = pl.scan_parquet(path)
            if start_time is not None:
                lf = lf.filter(pl.col("datetime") >= start_time.strftime("%Y-%m-%d %H:%M:%S"))
            if end_time is not None:
                lf = lf.filter(pl.col("datetime") <= end_time.strftime("%Y-%m-%d %H:%M:%S"))
            return lf.collect().to_dicts()
        except Exception as exc:  # noqa: BLE001
            logger.warning("读取标的缓存 %s 失败: %s", path, exc)
            return []

    def symbol_range(self, symbol: str, asset_type: str, freq: str) -> tuple[str | None, str | None, int]:
        path = self._symbol_path(symbol, asset_type, freq)
        if not path.exists():
            return None, None, 0
        try:
            df = pl.read_parquet(path, columns=["datetime"])
            if df.is_empty():
                return None, None, 0
            return str(df["datetime"].min()), str(df["datetime"].max()), df.height
        except Exception:  # noqa: BLE001
            return None, None, 0

    def upsert_symbol_bars(self, symbol: str, asset_type: str, freq: str, new_bars: list[dict]) -> int:
        if not new_bars:
            return 0
        path = self._symbol_path(symbol, asset_type, freq)
        new_df = self._bars_to_df(new_bars)
        if new_df.is_empty():
            return 0
        with self._lock:
            if path.exists():
                try:
                    old_df = pl.read_parquet(path)
                except Exception as exc:  # noqa: BLE001
                    logger.error("读取旧标的缓存 %s 失败，拒绝覆盖以防丢失历史: %s", path, exc)
                    raise
                merged = (
                    pl.concat([old_df, new_df], how="vertical_relaxed")
                    .unique(subset=["symbol", "datetime"], keep="last")
                    .sort(["symbol", "datetime"])
                )
            else:
                merged = new_df
            self._write_atomic(merged, path)
            return merged.height

    def stats(self) -> dict:
        daily_files = sorted(self._daily_dir.glob("*.parquet"))
        by_sym_files = list(self._symbol_dir.rglob("*.parquet"))
        daily_bytes = sum(f.stat().st_size for f in daily_files)
        sym_bytes = sum(f.stat().st_size for f in by_sym_files)
        with self._lock:
            finalized_cnt = len(self._load_finalized(strict=False))
        return {
            "daily_1m_files": len(daily_files),
            "daily_1m_mb": round(daily_bytes / (1024 * 1024), 2),
            "symbol_cache_files": len(by_sym_files),
            "symbol_cache_mb": round(sym_bytes / (1024 * 1024), 2),
            "finalized_days_count": finalized_cnt,
            "df_cache_days": len(self._df_cache),
        }


storage = ParquetStorage()
