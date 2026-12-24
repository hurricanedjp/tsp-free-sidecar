"""免费 HTTP 公开数据源适配器：腾讯财经 + 新浪财经 + 东方财富兜底（彻底绕过环境代理）。"""
from __future__ import annotations

import asyncio
import json
import logging
import math
import re
import time
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import httpx

from app.symbols import normalize_symbol, to_eastmoney_secid, to_tencent

logger = logging.getLogger(__name__)

_BJ_TZ = ZoneInfo("Asia/Shanghai")

_EM_KLT_MAP = {
    "1m": "1",
    "5m": "5",
    "15m": "15",
    "30m": "30",
    "60m": "60",
}

_SINA_SCALE_MAP = {
    "5m": "5",
    "15m": "15",
    "30m": "30",
    "60m": "60",
}

_QQ_MKLINE_MAP = {
    "5m": "m5",
    "15m": "m15",
    "30m": "m30",
    "60m": "m60",
}

_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
    ),
    "Referer": "https://quote.eastmoney.com/",
}

_QQ_LINE_RE = re.compile(r'v_([a-z]{2}\d{6})="([^"]+)";')


def _safe_float(val: object) -> float | None:
    if val is None or val == "":
        return None
    try:
        f = float(val)
    except (TypeError, ValueError):
        return None
    return f if math.isfinite(f) else None


def _parse_qq_timestamp(raw: str) -> int | None:
    text = (raw or "").strip()
    if len(text) == 14 and text.isdigit():
        try:
            dt = datetime.strptime(text, "%Y%m%d%H%M%S").replace(tzinfo=_BJ_TZ)
            return int(dt.timestamp() * 1000)
        except ValueError:
            return None
    return None


def _parse_qq_quote_line(tc_code: str, payload: str, sym_map: dict[str, str]) -> dict | None:
    parts = payload.split("~")
    if len(parts) < 38:
        return None
    sym = sym_map.get(tc_code)
    if not sym:
        exch = tc_code[:2].upper()
        sym = normalize_symbol(f"{parts[2]}.{exch}")

    last = _safe_float(parts[3])
    prev = _safe_float(parts[4])
    open_p = _safe_float(parts[5])
    if last is None or prev is None:
        return None

    # 字段 35 形如 "12.18/1234706/1495979123"，第三段精确到元
    volume = _safe_float(parts[6]) or 0.0  # 单位: 手
    amount: float | None = None
    slash_parts = parts[35].split("/") if len(parts) > 35 else []
    if len(slash_parts) >= 3:
        amount = _safe_float(slash_parts[2])
    if amount is None:
        wan = _safe_float(parts[37])
        if wan is not None:
            amount = wan * 10000.0

    high_p = _safe_float(parts[33]) or last
    low_p = _safe_float(parts[34]) or last
    change_amount = round(last - prev, 4)
    change_pct = round(change_amount / prev, 6) if prev else None
    raw_dt_str = (parts[30] or "").strip()
    trade_date = (
        f"{raw_dt_str[:4]}-{raw_dt_str[4:6]}-{raw_dt_str[6:8]}"
        if len(raw_dt_str) >= 8 and raw_dt_str[:8].isdigit()
        else None
    )
    ts_ms = _parse_qq_timestamp(parts[30])

    bids: list[list[float | int]] = []
    asks: list[list[float | int]] = []
    for i in range(5):
        bp = _safe_float(parts[9 + i * 2])
        bv = _safe_float(parts[10 + i * 2])
        if bp is not None and bv is not None and ((bp > 0 and bv > 0) or (bp == 0 and bv == 0)):
            bids.append([bp, int(bv)])
        ap = _safe_float(parts[19 + i * 2])
        av = _safe_float(parts[20 + i * 2])
        if ap is not None and av is not None and ((ap > 0 and av > 0) or (ap == 0 and av == 0)):
            asks.append([ap, int(av)])

    return {
        "symbol": sym,
        "name": parts[1] or None,
        "last_price": last,
        "prev_close": prev,
        "open": open_p if open_p is not None else last,
        "high": high_p,
        "low": low_p,
        "volume": volume,
        "amount": amount,
        "change_pct": change_pct,
        "change_amount": change_amount,
        "trade_date": trade_date,
        "timestamp": ts_ms,
        "bids": bids,
        "asks": asks,
    }


def _parse_qq_day_bars(norm_sym: str, date_raw: str, rows: list[str]) -> list[dict]:
    """将腾讯单日分时累计序列转化为严格 240 根/日 (09:31~11:30, 13:01~15:00) 1m K 线。"""
    if len(date_raw) != 8 or not rows:
        return []
    date_fmt = f"{date_raw[:4]}-{date_raw[4:6]}-{date_raw[6:8]}"
    bars: list[dict] = []
    prev_cum_vol = 0.0
    prev_cum_amt = 0.0
    prev_price: float | None = None

    for item in rows:
        parts = str(item).split()
        if len(parts) < 3:
            continue
        hhmm = parts[0].zfill(4)
        price = _safe_float(parts[1])
        cum_vol = _safe_float(parts[2])
        cum_amt = _safe_float(parts[3]) if len(parts) >= 4 else None
        if price is None or price <= 0 or cum_vol is None:
            continue

        # 09:30 集合竞价价作为 09:31 开盘参考，其成交量额并入 09:31 首根 K 线
        if hhmm == "0930":
            prev_price = price
            continue
        # 13:00 午间点不单独出 bar，如有微调并入 13:01
        if hhmm == "1300":
            prev_price = price
            continue
        if not (("0931" <= hhmm <= "1130") or ("1301" <= hhmm <= "1500")):
            continue

        delta_vol = max(0.0, cum_vol - prev_cum_vol)
        prev_cum_vol = cum_vol
        if cum_amt is not None:
            delta_amt = max(0.0, cum_amt - prev_cum_amt)
            prev_cum_amt = cum_amt
        else:
            # 腾讯北交所仅返回 3 段 (hhmm price cum_vol)，按成交量(手)*100*价格补齐成交额(元)
            delta_amt = delta_vol * 100.0 * price

        open_p = prev_price if prev_price is not None else price
        prev_price = price
        dt_str = f"{date_fmt} {hhmm[:2]}:{hhmm[2:4]}:00"
        bars.append({
            "symbol": norm_sym,
            "datetime": dt_str,
            "open": open_p,
            "high": max(open_p, price),
            "low": min(open_p, price),
            "close": price,
            "volume": round(delta_vol, 2),
            "amount": round(delta_amt, 2),
        })
    return bars


class HttpSourcesClient:
    """异步 HTTP 免费数据源客户端（trust_env=False 绕过代理）。"""

    def __init__(self) -> None:
        self._client = httpx.AsyncClient(
            trust_env=False,
            headers=_HEADERS,
            timeout=httpx.Timeout(6.0, connect=3.0),
            limits=httpx.Limits(max_connections=32, max_keepalive_connections=16, keepalive_expiry=15.0),
        )
        self._cal_lock = asyncio.Lock()
        self._cal_days: list[str] = []
        self._cal_ts: float = 0.0
        self._cal_bj_date: str = ""
        self._cal_bj_hhmm: int = 0
        self._cal_stale: bool = False
        self._cal_last_fail_ts: float = 0.0

    @property
    def cal_is_stale(self) -> bool:
        return self._cal_stale

    async def fetch_recent_trading_days(self, max_age_sec: float = 180.0) -> list[str]:
        """基于上证指数近5日1m接口提取真实交易日列表（升序，失败标记 stale 并短退避）。"""
        now_bj = datetime.now(_BJ_TZ).replace(tzinfo=None)
        bj_date = now_bj.strftime("%Y-%m-%d")
        bj_hhmm = now_bj.hour * 100 + now_bj.minute
        now_ts = time.time()

        def _is_cal_fresh() -> bool:
            if not self._cal_days or self._cal_stale or (now_ts - self._cal_ts) > max_age_sec:
                return False
            if self._cal_bj_date != bj_date:
                return False
            # 跨越 09:31 开盘或 15:01 收盘临界点时强制失效刷新
            if self._cal_bj_hhmm < 931 <= bj_hhmm:
                return False
            if self._cal_bj_hhmm < 1501 <= bj_hhmm:
                return False
            return True

        if _is_cal_fresh():
            return list(self._cal_days)
        if self._cal_last_fail_ts > 0 and (now_ts - self._cal_last_fail_ts) < 15.0:
            self._cal_stale = True
            return list(self._cal_days)

        async with self._cal_lock:
            now_bj = datetime.now(_BJ_TZ).replace(tzinfo=None)
            bj_date = now_bj.strftime("%Y-%m-%d")
            bj_hhmm = now_bj.hour * 100 + now_bj.minute
            now_ts = time.time()
            if _is_cal_fresh():
                return list(self._cal_days)
            if self._cal_last_fail_ts > 0 and (now_ts - self._cal_last_fail_ts) < 15.0:
                self._cal_stale = True
                return list(self._cal_days)
            bars = await self.fetch_qq_5d_1m("000001.SH")
            if bars:
                days = sorted({b["datetime"][:10] for b in bars if b.get("datetime")})
                if days:
                    self._cal_days = days
                    self._cal_ts = now_ts
                    self._cal_bj_date = bj_date
                    self._cal_bj_hhmm = bj_hhmm
                    self._cal_stale = False
                    self._cal_last_fail_ts = 0.0
                    return list(self._cal_days)
            self._cal_stale = True
            self._cal_last_fail_ts = now_ts
            return list(self._cal_days)

    async def close(self) -> None:
        await self._client.aclose()

    async def fetch_qq_quotes_batch(
        self,
        symbols: list[str],
        batch_size: int = 60,
        concurrency: int = 12,
    ) -> list[dict]:
        """高并发拉取腾讯实时快照 + 五档盘口。"""
        sym_map: dict[str, str] = {}
        tc_codes: list[str] = []
        for sym in symbols:
            norm = normalize_symbol(sym)
            tc = to_tencent(norm)
            if tc and tc not in sym_map:
                sym_map[tc] = norm
                tc_codes.append(tc)
        if not tc_codes:
            return []

        sem = asyncio.Semaphore(concurrency)
        chunks = [tc_codes[i : i + batch_size] for i in range(0, len(tc_codes), batch_size)]

        async def _pull_chunk(chunk: list[str]) -> list[dict]:
            url = f"https://qt.gtimg.cn/q={','.join(chunk)}"
            async with sem:
                text = ""
                for attempt in range(2):
                    try:
                        resp = await self._client.get(url)
                        resp.raise_for_status()
                        text = resp.content.decode("gbk", errors="ignore")
                        break
                    except Exception as exc:  # noqa: BLE001
                        if attempt == 0:
                            await asyncio.sleep(0.25)
                        else:
                            logger.warning("腾讯快照批次重试后仍失败 (%d只, 首股=%s): %s", len(chunk), chunk[0], exc)
                            return []
            out: list[dict] = []
            for m in _QQ_LINE_RE.finditer(text):
                rec = _parse_qq_quote_line(m.group(1), m.group(2), sym_map)
                if rec is not None:
                    out.append(rec)
            return out

        batches = await asyncio.gather(*(_pull_chunk(c) for c in chunks))
        merged: list[dict] = []
        for b in batches:
            merged.extend(b)
        return merged

    async def fetch_qq_5d_1m_result(self, symbol: str) -> tuple[list[dict], bool]:
        """腾讯最近 5 个交易日 1m 分钟线；返回 (bars, ok) 以区分网络失败与确认空数据。"""
        tc = to_tencent(symbol)
        if not tc:
            return [], True
        url = f"https://web.ifzq.gtimg.cn/appstock/app/day/query?code={tc}"
        payload = None
        for attempt in range(2):
            try:
                resp = await self._client.get(url)
                resp.raise_for_status()
                payload = json.loads(resp.text)
                break
            except Exception as exc:  # noqa: BLE001
                if attempt == 0:
                    await asyncio.sleep(0.2)
                else:
                    logger.warning("腾讯 5 日 1m 接口失败 (%s): %s", symbol, exc)
                    return [], False

        if not isinstance(payload, dict) or payload.get("code") not in (None, 0, "0"):
            logger.warning("腾讯 5 日 1m 业务码异常 (%s): code=%r", symbol, payload.get("code") if isinstance(payload, dict) else None)
            return [], False

        days = (((payload or {}).get("data") or {}).get(tc) or {}).get("data") or []
        norm_sym = normalize_symbol(symbol)
        bars: list[dict] = []
        # 腾讯返回的 days 通常按倒序排列，反转后按时间正序拼接
        for day_node in reversed(days):
            date_raw = str(day_node.get("date") or "").strip()
            raw_list = day_node.get("data") or []
            bars.extend(_parse_qq_day_bars(norm_sym, date_raw, raw_list))
        return bars, True

    async def fetch_qq_5d_1m(self, symbol: str) -> list[dict]:
        """腾讯最近 5 个交易日 1m 分钟线（主源，支持个股/ETF/指数）。"""
        bars, _ = await self.fetch_qq_5d_1m_result(symbol)
        return bars

    async def fetch_qq_intraday_1m(self, symbol: str) -> list[dict]:
        """腾讯当日 1 分钟分时兜底接口。"""
        tc = to_tencent(symbol)
        if not tc:
            return []
        url = f"https://web.ifzq.gtimg.cn/appstock/app/minute/query?code={tc}"
        try:
            resp = await self._client.get(url)
            resp.raise_for_status()
            payload = json.loads(resp.text)
        except Exception as exc:  # noqa: BLE001
            logger.warning("腾讯当日 1m 接口失败 (%s): %s", symbol, exc)
            return []

        node = ((payload.get("data") or {}).get(tc) or {}).get("data") or {}
        return _parse_qq_day_bars(
            normalize_symbol(symbol),
            str(node.get("date") or "").strip(),
            node.get("data") or [],
        )

    async def fetch_sina_kline_result(self, symbol: str, freq: str = "5m", datalen: int = 1970) -> tuple[list[dict], bool]:
        """新浪财经多周期分钟 K 主源；返回 (bars, ok) 以区分网络失败与确认空数据。"""
        tc = to_tencent(symbol)
        scale = _SINA_SCALE_MAP.get(freq)
        if not tc or not scale:
            return [], True
        url = "https://quotes.sina.cn/cn/api/jsonp_v2.php/var=/CN_MarketDataService.getKLineData"
        params = {
            "symbol": tc,
            "scale": scale,
            "ma": "no",
            "datalen": str(min(max(datalen, 1), 1970)),
        }
        try:
            resp = await self._client.get(url, params=params)
            resp.raise_for_status()
            txt = resp.text
            if txt.strip().lower() in ("null", "[]", "var=null;", "var=null"):
                return [], True
            start_idx = txt.find("[")
            end_idx = txt.rfind("]")
            if start_idx == -1 or end_idx <= start_idx:
                return [], False
            rows = json.loads(txt[start_idx : end_idx + 1])
        except Exception as exc:  # noqa: BLE001
            logger.warning("新浪 %s 接口失败 (%s): %s", freq, symbol, exc)
            return [], False

        norm_sym = normalize_symbol(symbol)
        bars: list[dict] = []
        for row in rows:
            dt_str = str(row.get("day") or "").strip()
            if len(dt_str) == 16:
                dt_str = f"{dt_str}:00"
            open_p = _safe_float(row.get("open"))
            high_p = _safe_float(row.get("high"))
            low_p = _safe_float(row.get("low"))
            close_p = _safe_float(row.get("close"))
            vol_shares = _safe_float(row.get("volume")) or 0.0
            amt = _safe_float(row.get("amount"))
            if None in (open_p, high_p, low_p, close_p) or open_p <= 0:
                continue
            bars.append({
                "symbol": norm_sym,
                "datetime": dt_str,
                "open": open_p,
                "high": high_p,
                "low": low_p,
                "close": close_p,
                "volume": round(vol_shares / 100.0, 2),  # 新浪为股 -> 转手
                "amount": round(amt, 2) if amt is not None else None,
            })
        return bars, True

    async def fetch_sina_kline(self, symbol: str, freq: str = "5m", datalen: int = 1970) -> list[dict]:
        """新浪财经多周期分钟 K 主源（支持个股/ETF/指数，单次最多 1970 根）。"""
        bars, _ = await self.fetch_sina_kline_result(symbol, freq=freq, datalen=datalen)
        return bars

    async def fetch_qq_mkline_result(self, symbol: str, freq: str = "5m", count: int = 640) -> tuple[list[dict], bool]:
        """腾讯多周期分钟 K 兜底接口；返回 (bars, ok) 以区分网络失败与确认空数据。"""
        tc = to_tencent(symbol)
        key = _QQ_MKLINE_MAP.get(freq)
        if not tc or not key:
            return [], True
        url = f"https://ifzq.gtimg.cn/appstock/app/kline/mkline?param={tc},{key},,{min(count, 640)}"
        try:
            resp = await self._client.get(url)
            resp.raise_for_status()
            payload = resp.json()
        except Exception as exc:  # noqa: BLE001
            logger.warning("腾讯 %s 接口失败 (%s): %s", freq, symbol, exc)
            return [], False

        if not isinstance(payload, dict) or payload.get("code") not in (None, 0, "0"):
            logger.warning("腾讯 %s 业务码异常 (%s): code=%r", freq, symbol, payload.get("code") if isinstance(payload, dict) else None)
            return [], False

        rows = (((payload.get("data") or {}).get(tc) or {}).get(key)) or []
        norm_sym = normalize_symbol(symbol)
        bars: list[dict] = []
        for row in rows:
            if not isinstance(row, list) or len(row) < 6:
                continue
            raw_dt = str(row[0]).strip()
            if len(raw_dt) != 12 or not raw_dt.isdigit():
                continue
            dt_str = f"{raw_dt[:4]}-{raw_dt[4:6]}-{raw_dt[6:8]} {raw_dt[8:10]}:{raw_dt[10:12]}:00"
            open_p = _safe_float(row[1])
            close_p = _safe_float(row[2])
            high_p = _safe_float(row[3])
            low_p = _safe_float(row[4])
            vol = _safe_float(row[5]) or 0.0  # 手
            if None in (open_p, close_p, high_p, low_p) or open_p <= 0:
                continue
            bars.append({
                "symbol": norm_sym,
                "datetime": dt_str,
                "open": open_p,
                "high": high_p,
                "low": low_p,
                "close": close_p,
                "volume": round(vol, 2),
                "amount": None,  # 腾讯 mkline 不提供可靠成交额，按契约置 None 不伪造
            })
        return bars, True

    async def fetch_qq_mkline(self, symbol: str, freq: str = "5m", count: int = 640) -> list[dict]:
        """腾讯多周期分钟 K 兜底接口（5m/15m/30m/60m，无精确成交额时 amount 置 None）。"""
        bars, _ = await self.fetch_qq_mkline_result(symbol, freq=freq, count=count)
        return bars

    async def _get_eastmoney_json(self, url: str, params: dict) -> dict | None:
        """东方财富接口短连接请求 + 单次重试，规避 keep-alive 断连。"""
        for attempt in range(2):
            try:
                async with httpx.AsyncClient(
                    trust_env=False,
                    headers={**_HEADERS, "Connection": "close"},
                    timeout=httpx.Timeout(8.0, connect=4.0),
                ) as em_client:
                    resp = await em_client.get(url, params=params)
                    resp.raise_for_status()
                    return resp.json()
            except Exception as exc:  # noqa: BLE001
                if attempt == 0:
                    await asyncio.sleep(0.3)
                else:
                    logger.warning("东财接口重试后仍失败 (%s): %s", url, exc)
        return None

    async def fetch_eastmoney_1m_recent_result(self, symbol: str, ndays: int = 5) -> tuple[list[dict], bool]:
        """东方财富最近 5 个交易日 1 分钟线兜底；返回 (bars, ok) 以区分网络失败与确认空数据。"""
        secid = to_eastmoney_secid(symbol)
        if not secid:
            return [], True
        url = "https://push2his.eastmoney.com/api/qt/stock/trends2/get"
        params = {
            "secid": secid,
            "fields1": "f1,f2,f3,f4,f5,f6,f7,f8,f9,f10,f11,f12,f13",
            "fields2": "f51,f52,f53,f54,f55,f56,f57,f58",
            "ndays": str(max(1, min(ndays, 5))),
        }
        payload = await self._get_eastmoney_json(url, params)
        if not isinstance(payload, dict):
            return [], False
        if payload.get("rc") not in (None, 0, "0"):
            return [], False

        trends = ((payload.get("data") or {}).get("trends")) or []
        norm_sym = normalize_symbol(symbol)
        bars: list[dict] = []
        for line in trends:
            cols = str(line).split(",")
            if len(cols) < 7:
                continue
            dt_str = cols[0].strip()
            if len(dt_str) == 16:
                dt_str = f"{dt_str}:00"
            hhmmss = dt_str[11:19]
            if not (("09:31:00" <= hhmmss <= "11:30:00") or ("13:01:00" <= hhmmss <= "15:00:00")):
                continue
            open_p = _safe_float(cols[1])
            close_p = _safe_float(cols[2])
            high_p = _safe_float(cols[3])
            low_p = _safe_float(cols[4])
            vol = _safe_float(cols[5]) or 0.0  # 手
            amt = _safe_float(cols[6]) or 0.0  # 元
            if None in (open_p, close_p, high_p, low_p) or open_p <= 0:
                continue
            bars.append({
                "symbol": norm_sym,
                "datetime": dt_str,
                "open": open_p,
                "high": high_p,
                "low": low_p,
                "close": close_p,
                "volume": vol,
                "amount": amt,
            })
        return bars, True

    async def fetch_eastmoney_1m_recent(self, symbol: str, ndays: int = 5) -> list[dict]:
        """东方财富最近 5 个交易日 1 分钟线兜底（已过滤 09:30 零开盘价畸变点）。"""
        bars, _ = await self.fetch_eastmoney_1m_recent_result(symbol, ndays=ndays)
        return bars

    async def fetch_eastmoney_kline_result(self, symbol: str, freq: str = "5m", limit: int = 1000) -> tuple[list[dict], bool]:
        """东方财富不复权分钟 K 兜底；返回 (bars, ok) 以区分网络失败与确认空数据。"""
        secid = to_eastmoney_secid(symbol)
        klt = _EM_KLT_MAP.get(freq)
        if not secid or not klt:
            return [], True
        url = "https://push2his.eastmoney.com/api/qt/stock/kline/get"
        params = {
            "secid": secid,
            "fields1": "f1,f2,f3,f4,f5,f6",
            "fields2": "f51,f52,f53,f54,f55,f56,f57,f58",
            "klt": klt,
            "fqt": "0",
            "lmt": str(limit),
            "end": "20500101",
        }
        payload = await self._get_eastmoney_json(url, params)
        if not isinstance(payload, dict):
            return [], False
        if payload.get("rc") not in (None, 0, "0"):
            return [], False

        klines = ((payload.get("data") or {}).get("klines")) or []
        norm_sym = normalize_symbol(symbol)
        bars: list[dict] = []
        for line in klines:
            cols = str(line).split(",")
            if len(cols) < 7:
                continue
            dt_str = cols[0].strip()
            if len(dt_str) == 16:
                dt_str = f"{dt_str}:00"
            open_p = _safe_float(cols[1])
            close_p = _safe_float(cols[2])
            high_p = _safe_float(cols[3])
            low_p = _safe_float(cols[4])
            vol = _safe_float(cols[5]) or 0.0
            amt = _safe_float(cols[6]) or 0.0
            if None in (open_p, close_p, high_p, low_p) or open_p <= 0:
                continue
            bars.append({
                "symbol": norm_sym,
                "datetime": dt_str,
                "open": open_p,
                "high": high_p,
                "low": low_p,
                "close": close_p,
                "volume": vol,
                "amount": amt,
            })
        return bars, True

    async def fetch_eastmoney_kline(self, symbol: str, freq: str = "5m", limit: int = 1000) -> list[dict]:
        """东方财富不复权分钟 K 兜底（5m/15m/30m/60m）。"""
        bars, _ = await self.fetch_eastmoney_kline_result(symbol, freq=freq, limit=limit)
        return bars

    async def fetch_qq_daily_result(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> tuple[list[dict], bool]:
        """腾讯不复权历史日 K；返回 (rows, ok) 以区分网络失败与确认空数据。"""
        tc = to_tencent(symbol)
        if not tc:
            return [], True

        end_dt = datetime.strptime(end_date, "%Y-%m-%d") if end_date else datetime.now()
        start_dt = (
            datetime.strptime(start_date, "%Y-%m-%d")
            if start_date
            else (end_dt - timedelta(days=30))
        )
        if start_dt > end_dt:
            return [], True

        norm_sym = normalize_symbol(symbol)
        dedup: dict[str, dict] = {}
        any_failed = False
        cur_start = start_dt
        while cur_start <= end_dt:
            cur_end = min(end_dt, cur_start + timedelta(days=599))
            url = (
                "https://proxy.finance.qq.com/ifzqgtimg/appstock/app/newfqkline/get"
                f"?param={tc},day,{cur_start.strftime('%Y-%m-%d')},{cur_end.strftime('%Y-%m-%d')},640,"
            )
            rows: list = []
            seg_ok = False
            for attempt in range(2):
                try:
                    resp = await self._client.get(url)
                    resp.raise_for_status()
                    payload = resp.json()
                    if not isinstance(payload, dict) or payload.get("code") not in (None, 0, "0"):
                        raise ValueError(f"腾讯日 K 业务码异常: {payload.get('code') if isinstance(payload, dict) else None}")
                    rows = ((payload.get("data") or {}).get(tc) or {}).get("day") or []
                    seg_ok = True
                    break
                except Exception as exc:  # noqa: BLE001
                    if attempt == 0:
                        await asyncio.sleep(0.2)
                    else:
                        logger.warning("腾讯日 K 接口失败 (%s %s~%s): %s", norm_sym, cur_start.date(), cur_end.date(), exc)
            if not seg_ok:
                any_failed = True

            for row in rows:
                if not isinstance(row, list) or len(row) < 6:
                    continue
                d_str = str(row[0]).strip()[:10]
                if (start_date and d_str < start_date) or (end_date and d_str > end_date):
                    continue
                open_p = _safe_float(row[1])
                close_p = _safe_float(row[2])
                high_p = _safe_float(row[3])
                low_p = _safe_float(row[4])
                vol = _safe_float(row[5]) or 0.0  # 手
                amt_wan = _safe_float(row[8]) if len(row) > 8 else None
                if None in (open_p, close_p, high_p, low_p) or open_p <= 0 or close_p <= 0 or vol <= 0:
                    continue
                dedup[d_str] = {
                    "symbol": norm_sym,
                    "date": d_str,
                    "open": open_p,
                    "high": high_p,
                    "low": low_p,
                    "close": close_p,
                    "volume": round(vol, 2),
                    "amount": round(amt_wan * 10000.0, 2) if amt_wan is not None else 0.0,
                }
            cur_start = cur_end + timedelta(days=1)

        out = [dedup[k] for k in sorted(dedup)]
        return out, (not any_failed)

    async def fetch_qq_daily(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> list[dict]:
        """腾讯不复权历史日 K（支持个股/ETF/指数/北交所，自动分段翻页）。"""
        rows, _ = await self.fetch_qq_daily_result(symbol, start_date, end_date)
        return rows


http_sources = HttpSourcesClient()
