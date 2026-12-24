"""夜间/周末全市场历史分钟 K 线慢速补齐脚本（自动跳过已封账日期，支持断点续传）。

示例（在容器内执行）：
  python scripts/backfill_history.py --freq 1m --days 5
  python scripts/backfill_history.py --freq 5m --days 365
"""
from __future__ import annotations

import argparse
import asyncio
import logging
import sys
import time
from collections import defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from app.aggregator import _bj_now, aggregator, finalizable_trading_days  # noqa: E402
from app.providers.http_sources import http_sources  # noqa: E402
from app.storage import storage  # noqa: E402
from app.symbols import registry  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("backfill")


async def run_backfill(
    freq: str,
    days: int,
    concurrency: int,
    include_etf: bool,
    include_index: bool,
    limit: int,
    force: bool = False,
) -> None:
    symbols = registry.all_symbols(include_etf=include_etf, include_index=include_index)
    if limit > 0:
        symbols = symbols[:limit]
    logger.info("开始补齐 %s 历史: 标的=%d, 天数=%d, concurrency=%d", freq, len(symbols), days, concurrency)

    sem = asyncio.Semaphore(concurrency)
    t0 = time.perf_counter()

    if freq == "1m":
        if limit == 0:
            # 复用分批流式 Polars 校准逻辑（避免整表 dict 内存爆炸与逻辑分叉）
            res = await aggregator.reconcile_with_tencent(days=days, auto_prune=False, force=force)
            logger.info("1m 全市场补齐结果: %s", res)
        else:
            day_buckets: dict[str, list[dict]] = defaultdict(list)

            async def _pull_1m(sym: str) -> list[dict]:
                async with sem:
                    bars, _ = await http_sources.fetch_qq_5d_1m_result(sym)
                    return bars

            results = await asyncio.gather(*(_pull_1m(s) for s in symbols))
            for bars in results:
                for b in bars:
                    day_buckets[b["datetime"][:10]].append(b)

            recent_days = sorted(day_buckets.keys())[-max(1, min(days, 5)) :]
            target_days = finalizable_trading_days(recent_days, _bj_now())
            logger.warning("传入 --limit=%d 测试模式，仅写入隔离文件 *.tmp.limit_test.part，绝不触碰正式日分区", limit)
            for day_str in target_days:
                bars = day_buckets[day_str]
                df = storage._bars_to_df(bars)
                if df.is_empty():
                    continue
                out_path = storage._daily_dir / f"{day_str}.tmp.limit_test.part"
                df.write_parquet(out_path, compression="zstd")
                logger.info("测试写入隔离文件 %s: %d 行", out_path.name, df.height)
    else:
        async def _pull_multi(sym: str) -> None:
            atype = registry.infer_asset_type(sym)
            async with sem:
                bars, _ = await http_sources.fetch_sina_kline_result(sym, freq=freq, datalen=1970)
            if bars:
                storage.upsert_symbol_bars(sym, atype, freq, bars)

        for i in range(0, len(symbols), 100):
            batch = symbols[i : i + 100]
            await asyncio.gather(*(_pull_multi(s) for s in batch))
            logger.info("进度: %d/%d (%.1fs)", min(i + 100, len(symbols)), len(symbols), time.perf_counter() - t0)

    await http_sources.close()
    logger.info("历史补齐完成，耗时 %.1fs，存储状态: %s", time.perf_counter() - t0, storage.stats())


def main() -> None:
    parser = argparse.ArgumentParser(description="TSP 免费全市场分钟历史补齐脚本")
    parser.add_argument("--freq", default="1m", choices=["1m", "5m", "15m", "30m", "60m"], help="补齐周期")
    parser.add_argument("--days", type=int, default=5, help="回溯自然日天数（1m 支持最近 5 个交易日）")
    parser.add_argument("--concurrency", type=int, default=12, help="异步并发数")
    parser.add_argument("--include-etf", action="store_true", default=True, help="包含 ETF")
    parser.add_argument("--include-index", action="store_true", default=True, help="包含指数")
    parser.add_argument("--limit", type=int, default=0, help="仅测试前 N 只标的（0 为全市场；非 0 时禁止封账）")
    parser.add_argument("--force", action="store_true", default=False, help="强制重刷已封账日分区")
    args = parser.parse_args()
    asyncio.run(run_backfill(args.freq, args.days, args.concurrency, args.include_etf, args.include_index, args.limit, args.force))


if __name__ == "__main__":
    main()
