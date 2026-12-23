"""从东方财富同步全市场真实历史股本变更表并原子写入 Parquet。"""
from __future__ import annotations

import argparse
import asyncio
import logging
import os
import sys
from pathlib import Path

import polars as pl

_ROOT = Path(__file__).resolve().parent.parent
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from app.providers.shares_sync import fetch_eastmoney_all_shares
from app.symbols import normalize_symbol

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("sync_shares")


def _load_valid_symbols(instruments_path: Path) -> set[str] | None:
    if not instruments_path.exists():
        logger.warning("未找到维表 %s，将不过滤标的集合", instruments_path)
        return None
    df = pl.read_parquet(instruments_path, columns=["symbol"])
    syms = {normalize_symbol(str(s)) for s in df["symbol"].drop_nulls().to_list()}
    return syms


def _atomic_write_parquet(df: pl.DataFrame, target: Path) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_name(f"{target.stem}.tmp.{os.getpid()}.parquet")
    df.write_parquet(tmp, compression="zstd")
    os.replace(tmp, target)


async def _run(args: argparse.Namespace) -> None:
    inst_path = Path(args.instruments)
    out_path = Path(args.output)
    valid_syms = _load_valid_symbols(inst_path)
    logger.info("开始拉取东财历史股本 (valid_symbols=%s)", len(valid_syms) if valid_syms is not None else "ALL")

    df = await fetch_eastmoney_all_shares(
        valid_symbols=valid_syms,
        page_size=args.page_size,
        concurrency=args.concurrency,
    )
    if df.is_empty():
        raise RuntimeError("拉取结果为空，拒绝覆盖目标文件")

    _atomic_write_parquet(df, out_path)

    total_syms = df["symbol"].n_unique()
    bj_syms = df.filter(pl.col("symbol").str.ends_with(".BJ"))["symbol"].n_unique()
    min_pe, max_pe = df["period_end"].min(), df["period_end"].max()
    min_ad, max_ad = df["announce_date"].min(), df["announce_date"].max()
    print(f"=== 写入完成: {out_path} ({out_path.stat().st_size / (1024 * 1024):.2f} MB) ===")
    print(f"总行数: {df.height}, 覆盖标的: {total_syms}, 北交所(.BJ)覆盖: {bj_syms}")
    if valid_syms:
        inst_bj = sum(1 for s in valid_syms if s.endswith(".BJ"))
        print(f"维表覆盖率: {total_syms}/{len(valid_syms)} ({total_syms / len(valid_syms) * 100:.2f}%), 北交所: {bj_syms}/{inst_bj}")
    print(f"period_end 范围: {min_pe} ~ {max_pe}")
    print(f"announce_date 范围: {min_ad} ~ {max_ad}")

    print("=== 关键标的最新记录抽样 ===")
    for sym in ("000001.SZ", "601318.SH", "920220.BJ", "920491.BJ"):
        sub = df.filter(pl.col("symbol") == sym).sort(["period_end", "announce_date"]).tail(2)
        if not sub.is_empty():
            print(sub)


def main() -> None:
    parser = argparse.ArgumentParser(description="同步东方财富历史股本变更表到 Parquet")
    parser.add_argument("--output", default="/cache/meta/shares_part.parquet", help="输出 Parquet 路径")
    parser.add_argument("--instruments", default="/tsp_data/instruments/instruments.parquet", help="TSP 个股维表路径")
    parser.add_argument("--page-size", type=int, default=5000)
    parser.add_argument("--concurrency", type=int, default=6)
    args = parser.parse_args()
    asyncio.run(_run(args))


if __name__ == "__main__":
    main()
