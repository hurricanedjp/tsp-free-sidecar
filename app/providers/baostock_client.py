"""Baostock 多年历史分钟 K 补齐适配器（仅股票与常见指数，5m/15m/30m/60m）。"""
from __future__ import annotations

import logging
import threading
from datetime import datetime

import baostock as bs

from app.config import settings
from app.symbols import normalize_symbol, to_baostock

logger = logging.getLogger(__name__)

_BS_FREQ_MAP = {
    "5m": "5",
    "15m": "15",
    "30m": "30",
    "60m": "60",
}


class BaostockClient:
    """线程锁串行化的 Baostock 延迟登录客户端。"""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._logged_in = False

    def _ensure_login(self) -> bool:
        if not settings.enable_baostock:
            return False
        if self._logged_in:
            return True
        try:
            lg = bs.login()
            if lg.error_code == "0":
                self._logged_in = True
                return True
            logger.warning("Baostock 登录失败: %s", lg.error_msg)
        except Exception as exc:  # noqa: BLE001
            logger.warning("Baostock 连接异常（可能官方服务器暂不可达）: %s", exc)
        return False

    def fetch_bars(
        self,
        symbol: str,
        asset_type: str,
        freq: str,
        start_time: datetime,
        end_time: datetime,
    ) -> list[dict]:
        bs_freq = _BS_FREQ_MAP.get(freq)
        bs_code = to_baostock(symbol)
        if not bs_freq or not bs_code or asset_type == "etf":
            return []

        norm_sym = normalize_symbol(symbol)
        with self._lock:
            if not self._ensure_login():
                return []
            try:
                rs = bs.query_history_k_data_plus(
                    bs_code,
                    "time,open,high,low,close,volume,amount",
                    start_date=start_time.strftime("%Y-%m-%d"),
                    end_date=end_time.strftime("%Y-%m-%d"),
                    frequency=bs_freq,
                    adjustflag="3",  # 3=不复权（对齐 TSP 原始价契约）
                )
                if rs.error_code != "0":
                    logger.warning("Baostock 查询失败 (%s %s): %s", norm_sym, freq, rs.error_msg)
                    self._logged_in = False
                    return []

                bars: list[dict] = []
                while rs.next():
                    row = rs.get_row_data()
                    if len(row) < 7:
                        continue
                    # Baostock time 格式为 "20240102093500000" (17位)
                    raw_t = str(row[0]).strip()
                    if len(raw_t) < 14:
                        continue
                    dt_str = (
                        f"{raw_t[:4]}-{raw_t[4:6]}-{raw_t[6:8]} "
                        f"{raw_t[8:10]}:{raw_t[10:12]}:{raw_t[12:14]}"
                    )
                    try:
                        open_p = float(row[1])
                        high_p = float(row[2])
                        low_p = float(row[3])
                        close_p = float(row[4])
                        vol_shares = float(row[5] or 0.0)
                        amt = float(row[6] or 0.0)
                    except ValueError:
                        continue
                    bars.append({
                        "symbol": norm_sym,
                        "datetime": dt_str,
                        "open": open_p,
                        "high": high_p,
                        "low": low_p,
                        "close": close_p,
                        "volume": round(vol_shares / 100.0, 2),  # 股 -> 手
                        "amount": round(amt, 2),
                    })
                return bars
            except Exception as exc:  # noqa: BLE001
                logger.warning("Baostock 拉取异常 (%s %s): %s", norm_sym, freq, exc)
                self._logged_in = False
                return []

    def fetch_daily(
        self,
        symbol: str,
        asset_type: str,
        start_date: str,
        end_date: str,
    ) -> list[dict]:
        """Baostock 不复权日 K 兜底（仅个股与常见指数）。"""
        bs_code = to_baostock(symbol)
        if not bs_code or asset_type == "etf":
            return []

        norm_sym = normalize_symbol(symbol)
        with self._lock:
            if not self._ensure_login():
                return []
            try:
                rs = bs.query_history_k_data_plus(
                    bs_code,
                    "date,open,high,low,close,volume,amount",
                    start_date=start_date,
                    end_date=end_date,
                    frequency="d",
                    adjustflag="3",
                )
                if rs.error_code != "0":
                    logger.warning("Baostock 日 K 查询失败 (%s): %s", norm_sym, rs.error_msg)
                    self._logged_in = False
                    return []

                bars: list[dict] = []
                while rs.next():
                    row = rs.get_row_data()
                    if len(row) < 7:
                        continue
                    try:
                        open_p = float(row[1])
                        high_p = float(row[2])
                        low_p = float(row[3])
                        close_p = float(row[4])
                        vol_shares = float(row[5] or 0.0)
                        amt = float(row[6] or 0.0)
                    except ValueError:
                        continue
                    if open_p <= 0 or close_p <= 0 or vol_shares <= 0:
                        continue
                    bars.append({
                        "symbol": norm_sym,
                        "date": str(row[0]).strip()[:10],
                        "open": open_p,
                        "high": high_p,
                        "low": low_p,
                        "close": close_p,
                        "volume": round(vol_shares / 100.0, 2),  # 股 -> 手
                        "amount": round(amt, 2),
                    })
                return bars
            except Exception as exc:  # noqa: BLE001
                logger.warning("Baostock 日 K 拉取异常 (%s): %s", norm_sym, exc)
                self._logged_in = False
                return []


baostock_client = BaostockClient()
