"""标的维表加载与多上游代码格式转换（含维表防缩水保护）。"""
from __future__ import annotations

import logging
import threading
from pathlib import Path

import polars as pl

from app.config import settings

logger = logging.getLogger(__name__)


def normalize_symbol(symbol: str) -> str:
    """统一转换为 TSP 标准代码格式（如 000001.SZ / 600519.SH / 510300.SH）。"""
    text = (symbol or "").strip().upper()
    if "." in text:
        code, exch = text.split(".", 1)
        if exch in ("SH", "SZ", "BJ"):
            return f"{code}.{exch}"
        if exch in ("SS", "XSHG"):
            return f"{code}.SH"
        if exch in ("XSHE",):
            return f"{code}.SZ"
    if text.startswith(("SH", "SZ", "BJ")) and len(text) == 8:
        return f"{text[2:]}.{text[:2]}"
    if len(text) == 6 and text.isdigit():
        if text.startswith(("92", "4", "8")):
            return f"{text}.BJ"
        if text.startswith(("6", "5", "9")):
            return f"{text}.SH"
        return f"{text}.SZ"
    return text


def parse_symbol(symbol: str) -> tuple[str, str]:
    """拆分标准化代码为 (6位代码, 交易所后缀 SH/SZ/BJ)。"""
    norm = normalize_symbol(symbol)
    if "." not in norm:
        return norm, ""
    code, exch = norm.split(".", 1)
    return code, exch


def to_eastmoney_secid(symbol: str) -> str | None:
    """转为东方财富 secid：沪市 1.xxxxxx，深/京市 0.xxxxxx。"""
    code, exch = parse_symbol(symbol)
    if exch == "SH":
        return f"1.{code}"
    if exch in ("SZ", "BJ"):
        return f"0.{code}"
    return None


def to_tencent(symbol: str) -> str | None:
    """转为腾讯行情代码：sh600519 / sz000001 / bj430047。"""
    code, exch = parse_symbol(symbol)
    if exch in ("SH", "SZ", "BJ"):
        return f"{exch.lower()}{code}"
    return None


def to_baostock(symbol: str) -> str | None:
    """转为 Baostock 代码：sh.600519 / sz.000001（不支持北交所与 ETF）。"""
    code, exch = parse_symbol(symbol)
    if exch in ("SH", "SZ"):
        return f"{exch.lower()}.{code}"
    return None


def _split_by_exchange(symbols: list[str]) -> dict[str, list[str]]:
    grouped: dict[str, list[str]] = {"SH": [], "SZ": [], "BJ": []}
    for s in symbols:
        _, exch = parse_symbol(s)
        if exch in grouped:
            grouped[exch].append(s)
    return grouped


def _merge_exchange_shrink(
    new_list: list[str],
    old_list: list[str],
    label: str,
    *,
    min_old_count: int,
    exchanges: tuple[str, ...],
) -> list[str]:
    if not old_list:
        return new_list
    old_by_ex = _split_by_exchange(old_list)
    new_by_ex = _split_by_exchange(new_list)
    to_restore: list[str] = []
    for ex in exchanges:
        old_ex = old_by_ex.get(ex, [])
        new_ex = new_by_ex.get(ex, [])
        if len(old_ex) >= min_old_count and len(new_ex) < int(len(old_ex) * 0.5):
            logger.warning(
                "检测到 %s 维表 %s 交易所缩水 (%d -> %d), 自动合并保留旧集合防漏抓",
                label, ex, len(old_ex), len(new_ex),
            )
            to_restore.extend(old_ex)
    if not to_restore:
        return new_list
    return list(dict.fromkeys(new_list + to_restore))


class InstrumentRegistry:
    """从 TSP 只读挂载目录加载股票/ETF/指数维表并防缩水保护。"""

    def __init__(self, tsp_data_dir: Path | None = None, cache_dir: Path | None = None) -> None:
        self._dir = tsp_data_dir or settings.tsp_data_dir
        self._cache_dir = cache_dir or settings.cache_dir
        self._lock = threading.Lock()
        self._mtimes: dict[str, float] = {}
        self._stocks: list[str] = []
        self._etfs: list[str] = []
        self._indices: list[str] = []
        self._asset_map: dict[str, str] = {}
        self._names: dict[str, str] = {}

    def _parquet_files(self) -> dict[str, Path]:
        return {
            "stock": self._dir / "instruments" / "instruments.parquet",
            "etf": self._dir / "instruments_etf" / "instruments_etf.parquet",
            "index": self._dir / "instruments_index" / "instruments_index.parquet",
        }

    def _supplement_stocks_from_partitions(self, missing_exchanges: set[str] | None = None) -> list[str]:
        """当主维表缺失部分交易所（如缺北交所/深市）时，按优先级从日K/缓存1m/分钟分区补全活跃股票池。"""
        want = missing_exchanges if missing_exchanges else {"SH", "SZ", "BJ"}
        candidates: list[Path] = []
        kline_daily_dir = self._dir / "kline_daily"
        if kline_daily_dir.exists():
            candidates.extend(sorted(kline_daily_dir.glob("date=*/part.parquet"), reverse=True)[:3])
        cache_1m_dir = self._cache_dir / "parquet" / "1m"
        if cache_1m_dir.exists():
            candidates.extend(sorted(cache_1m_dir.glob("*.parquet"), reverse=True)[:2])
        kline_min_dir = self._dir / "kline_minute"
        if kline_min_dir.exists():
            candidates.extend(sorted(kline_min_dir.glob("date=*/part.parquet"), reverse=True)[:5])

        found: list[str] = []
        seen: set[str] = set()
        for p in candidates:
            try:
                df = pl.read_parquet(p, columns=["symbol"]).unique()
                for raw in df["symbol"].drop_nulls().to_list():
                    sym = normalize_symbol(str(raw))
                    _, exch = parse_symbol(sym)
                    if exch in want and sym not in seen:
                        seen.add(sym)
                        found.append(sym)
            except Exception:  # noqa: BLE001
                continue
        return found

    def _needs_reload(self) -> bool:
        for asset_type, path in self._parquet_files().items():
            mtime = path.stat().st_mtime if path.exists() else -1.0
            if self._mtimes.get(asset_type) != mtime:
                return True
        return False

    def refresh_if_needed(self) -> None:
        if not self._needs_reload():
            return
        with self._lock:
            if not self._needs_reload():
                return
            stocks: list[str] = []
            etfs: list[str] = []
            indices: list[str] = []
            asset_map: dict[str, str] = {}
            names: dict[str, str] = dict(self._names)

            for asset_type, path in self._parquet_files().items():
                if not path.exists():
                    self._mtimes[asset_type] = -1.0
                    continue
                try:
                    df = pl.read_parquet(path, columns=["symbol", "name"])
                    for row in df.iter_rows(named=True):
                        sym = normalize_symbol(str(row["symbol"]))
                        name = str(row.get("name") or "")
                        if name:
                            names[sym] = name
                        asset_map[sym] = asset_type
                        if asset_type == "stock":
                            stocks.append(sym)
                        elif asset_type == "etf":
                            etfs.append(sym)
                        else:
                            indices.append(sym)
                    self._mtimes[asset_type] = path.stat().st_mtime
                except Exception as exc:  # noqa: BLE001
                    logger.warning("读取维表 %s 失败: %s", path, exc)

            # 热更新防缩水保护: 按交易所拦截整板块骤降，以及整体股票 <70% 保护
            stocks = _merge_exchange_shrink(
                stocks, self._stocks, "stock", min_old_count=50, exchanges=("SH", "SZ", "BJ")
            )
            if self._stocks and len(stocks) < int(len(self._stocks) * 0.7):
                logger.warning(
                    "检测到股票维表缩水 (%d -> %d), 自动合并旧集合防漏抓",
                    len(self._stocks), len(stocks),
                )
                stocks = list(dict.fromkeys(stocks + self._stocks))
            for s in stocks:
                asset_map.setdefault(s, "stock")

            etfs = _merge_exchange_shrink(
                etfs, self._etfs, "etf", min_old_count=20, exchanges=("SH", "SZ")
            )
            etfs = etfs if etfs or not self._etfs else list(self._etfs)
            for s in etfs:
                asset_map.setdefault(s, "etf")

            indices = _merge_exchange_shrink(
                indices, self._indices, "index", min_old_count=20, exchanges=("SH", "SZ")
            )
            indices = indices if indices or not self._indices else list(self._indices)
            for s in indices:
                asset_map.setdefault(s, "index")

            # 冷启动交易所级缺口兜底（即使总股票数 >=4000，例如单缺北交所 BJ 也要补齐）
            ex_counts = _split_by_exchange(stocks)
            missing_exchanges: set[str] = set()
            if len(ex_counts["SH"]) < 1000:
                missing_exchanges.add("SH")
            if len(ex_counts["SZ"]) < 1000:
                missing_exchanges.add("SZ")
            if len(ex_counts["BJ"]) < 100:
                missing_exchanges.add("BJ")
            if missing_exchanges:
                extra = self._supplement_stocks_from_partitions(missing_exchanges)
                if extra:
                    etf_set = set(etfs)
                    idx_set = set(indices)
                    merged_stocks = list(stocks)
                    seen = set(stocks)
                    for s in extra:
                        if s not in seen and s not in etf_set and s not in idx_set:
                            seen.add(s)
                            merged_stocks.append(s)
                            asset_map.setdefault(s, "stock")
                    if len(merged_stocks) > len(stocks):
                        logger.info(
                            "维表按缺失交易所 %s 补充活跃股票池: %d -> %d",
                            sorted(missing_exchanges), len(stocks), len(merged_stocks),
                        )
                    stocks = merged_stocks

            self._stocks = stocks
            self._etfs = etfs
            self._indices = indices
            self._asset_map = asset_map
            self._names = names
            logger.info(
                "维表加载完成: stocks=%d, etfs=%d, indices=%d",
                len(self._stocks), len(self._etfs), len(self._indices),
            )

    def infer_asset_type(self, symbol: str, hint: str | None = None) -> str:
        if hint in ("stock", "etf", "index"):
            return hint
        self.refresh_if_needed()
        norm = normalize_symbol(symbol)
        if norm in self._asset_map:
            return self._asset_map[norm]
        code, exch = parse_symbol(norm)
        if exch == "SH" and code.startswith(("51", "56", "58", "50")):
            return "etf"
        if exch == "SZ" and code.startswith(("15", "16")):
            return "etf"
        if exch == "SH" and code.startswith("000"):
            return "index"
        if exch == "SZ" and code.startswith("399"):
            return "index"
        return "stock"

    def all_symbols(self, include_etf: bool = True, include_index: bool = False) -> list[str]:
        self.refresh_if_needed()
        out = list(self._stocks)
        if include_etf:
            out.extend(self._etfs)
        if include_index:
            out.extend(self._indices)
        return list(dict.fromkeys(out))

    def get_name(self, symbol: str) -> str | None:
        self.refresh_if_needed()
        return self._names.get(normalize_symbol(symbol))


registry = InstrumentRegistry()
