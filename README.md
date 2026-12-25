# tsp-free-sidecar

零侵入扩展 [Tick Stock Panel (TSP)](https://github.com/shy3130/tick-stock-panel) 的免费 A 股数据源 Sidecar 服务。通过 TSP 自定义数据源机制，在不修改官方镜像的前提下提供 `daily`、`minute`、`full_minute`、`depth5` 四个数据集（上游为腾讯行情、新浪财经与东方财富兜底，已移除 Baostock）。

## 容器拓扑与路由分工

- **共享网络**：`tsp-net`（`tsp` 通过 `http://free-data-sidecar:3021` 访问本服务）。
- **宿主机调试端口**：`127.0.0.1:13021 -> 3021`。
- **数据卷**：
  - `/home/hurri/tsp-free-sidecar/cache -> /cache`（7 日滚动 ZSTD Parquet 缓存与 `finalized_days.json`）
  - `/home/hurri/data -> /tsp_data:ro`（只读加载 TSP 股票/ETF/指数维表）
- **职责分工**：
  - `free_minute_sidecar`：`daily`、`minute`（1m/5m/15m/30m/60m）、`full_minute`、`depth5`
  - `fuyao`（TSP 内保持）：`adj_factor`、`realtime`、`financial`
  - 预留扩展：环境变量 `QMT_BRIDGE_URL` 启用时优先透传给宿主机 miniQMT，失败自动回退免费源。

## 目录结构

```text
app/
  main.py                    # FastAPI 入口、/health、/tsp/*、/admin/reconcile-today、symbols 上限校验
  config.py                  # 环境变量配置（默认 AGGREGATOR_INTERVAL_SEC=10，HTTPX_LOG_LEVEL=WARNING）
  symbols.py                 # 代码标准化（含北交所 92/43/83、B 股）与维表防缩水保护
  storage.py                 # Parquet 按日分区/按标的缓存、Polars 120s TTL、原子写入与损坏熔断
  aggregator.py              # 盘中快照聚合 1m、连续覆盖校验、盘后腾讯 5 日流式校准与自愈守护循环
  router_service.py          # 多源路由、本地快路径、快照日 K、负缓存与防跨临界点失效
  providers/
    http_sources.py          # 腾讯/新浪/东财异步客户端（trust_env=False 绕过本机代理）
    qmt_bridge.py            # 可选 miniQMT 转发客户端
    shares_sync.py           # 东财历史股本变更解析与拉取（防前泄公告日口径）
scripts/
  backfill_history.py        # 手动补齐历史分钟 K（--limit 时仅写 *.tmp.limit_test.part）
  sync_shares.py             # 手动同步历史股本表
  reconnect-tsp.sh           # 确保 tsp 与 free-data-sidecar 同处 tsp-net
tests/
  helpers.py                 # 公共夹具与导入期临时目录隔离（不触碰真实 /cache 与 /tsp_data）
  test_parsers_and_symbols.py
  test_storage.py
  test_aggregator_and_reconcile.py
  test_router_service.py
```

## 核心设计不变量

1. **内存与 Swap 红线**：已收盘 1m 日分区通过 `storage.py` 的 Polars DataFrame 缓存（120s TTL、最多 2 天、校验 `mtime_ns`）按需读取，禁止恢复全市场 Python `dict` 常驻内存。
2. **封账与健康门禁**：盘中绝不提前封账当日（`>= 15:06` 才允许）；写入封账需同时满足绝对下限（标的 `>= 4000`、总行数 `>= 800,000`、每股满根 `>= 235`、收盘 `15:00` 占比 `>= 95%`、三市场下限 `SH>=1000 / SZ>=1000 / BJ>=100`）与动态相对基线（`>= 98%` 近期健康基线、`>= 90%` 维表下限）。仅过绝对门槛但未达动态基线的分区以 `finalize=False` 暂存并等待下轮并集补齐；快路径在近 5 日可自愈窗口内强制校验健康度。
3. **故障与空数据隔离**：上游接口统一以 `(rows, ok)` 区分网络/业务码异常（`ok=False`）与确认空数据（`ok=True`）；`ok=False` 绝不写入负缓存，也绝不在 `reconcile` 中触发当日空返回跳过。
4. **上游协议与口径**：
   - 五档盘口保留涨跌停合法全零档位 `[0.0, 0]` 与整型挂单量，丢弃半零畸形档位 `(bp>0, bv==0)`；
   - 腾讯北交所分时仅返回 3 列（缺成交额），按 `delta_vol * 100 * price` 补齐成交额（元）；沪深 4 列沿用累计成交额差值；
   - 新浪分钟 K 成交量单位为股，落库前除以 100 转为手；腾讯 `mkline` 不提供可靠成交额时置 `None`；
   - 东财 `1m` 过滤至标准交易时段（`09:31–11:30`、`13:01–15:00`），短连接 `Connection: close` 规避 keep-alive 断连。
5. **损坏熔断与原子写**：`finalized_days.json` 损坏时保留 `.corrupt.<mtime_ns>` 备份并拒绝覆写（`reconcile` 零外网请求中止）；`upsert_symbol_bars` 遇损坏旧文件抛异常拒绝覆盖；启动时自动清理残留 `*.tmp.*`。

## 常用运维与验证

### 1. 重建并启动容器（宿主机无 `docker compose`）

```bash
docker build -t tsp-free-data-sidecar:latest /home/hurri/tsp-free-sidecar && \
docker rm -f free-data-sidecar && \
docker run -d --name free-data-sidecar --restart unless-stopped \
  --memory 4g --network tsp-net \
  --add-host host.docker.internal:host-gateway \
  --log-opt max-size=20m --log-opt max-file=3 \
  -e TZ=Asia/Shanghai \
  -e SIDECAR_PORT=3021 \
  -e SIDECAR_CACHE_DIR=/cache \
  -e TSP_DATA_DIR=/tsp_data \
  -e FULL_MINUTE_RETENTION_DAYS=7 \
  -e AGGREGATOR_INTERVAL_SEC=10 \
  -e HTTPX_LOG_LEVEL=WARNING \
  -e HTTP_PROXY= -e HTTPS_PROXY= -e http_proxy= -e https_proxy= \
  -v /home/hurri/tsp-free-sidecar/cache:/cache \
  -v /home/hurri/data:/tsp_data:ro \
  -p 127.0.0.1:13021:3021 \
  tsp-free-data-sidecar:latest
```

### 2. 离线回归测试与隔离验证

优先使用专属隔离验证脚本（独立 `:verify` 镜像、临时端口 `13022` 与临时空 `/cache`，不触碰线上 `free-data-sidecar` 与生产 `cache/`）一次性跑完 45 项离线单测与 HTTP 契约验证：

```bash
RUN_ID=$(.agents/skills/verify-sidecar/scripts/verify_sidecar.sh launch)
.agents/skills/verify-sidecar/scripts/verify_sidecar.sh doctor --run-id "${RUN_ID}"
.agents/skills/verify-sidecar/scripts/verify_sidecar.sh drive all --run-id "${RUN_ID}"
.agents/skills/verify-sidecar/scripts/verify_sidecar.sh cleanup --run-id "${RUN_ID}"
```

如需对已上线容器做快速单测复核，须先确认线上镜像已包含 `tests/helpers.py` 的导入期隔离补丁（`4d94fc8` 及之后构建），否则测试会触碰真实 `/cache` 与 `/tsp_data`：

```bash
docker exec free-data-sidecar python -m unittest discover -s tests -v
```

`tests/helpers.py` 会在导入 `app.*` 前自动将 `SIDECAR_CACHE_DIR` 与 `TSP_DATA_DIR` 重定向到临时目录并清除 `QMT_BRIDGE_URL`，确保测试不触碰真实 `/cache`、`/tsp_data` 或外部 QMT 桥。

### 3. 健康巡检与跨容器联通

```bash
curl -sS --noproxy '*' http://127.0.0.1:13021/health | python3 -m json.tool
docker exec tsp python -c "import urllib.request; print(urllib.request.urlopen('http://free-data-sidecar:3021/health', timeout=5).status)"
```

### 4. 手动回补历史（避开盘后同步窗口）

```bash
docker exec free-data-sidecar python scripts/backfill_history.py --freq 1m --days 5
```

> **盘后避坑窗口**：每个交易日 **15:00–15:35** 期间避免重启 Sidecar 或手动运行 `backfill_history.py`，以免干扰 TSP `15:02` 五档封板、Sidecar `15:06–15:20` 自动校准（以及和手动 backfill 并发写 `finalized_days.json`）和 TSP `15:35` 盘后主同步。

## 安全约定

- 严禁提交 `.tsp_api_token`、`cache/` 或任何明文凭据。
