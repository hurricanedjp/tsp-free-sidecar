---
name: verify-sidecar
description: "Verify tsp-free-sidecar in an isolated Docker container (ephemeral port 13022 and temp cache dir) without disturbing the live free-data-sidecar (13021) or TSP syncs. Use after modifying app/, scripts/, or tests/ in /home/hurri/tsp-free-sidecar."
---

# Verify tsp-free-sidecar

Drive `tsp-free-sidecar` end to end through its real HTTP service inside an isolated container, prove contract compliance, and leave evidence behind after teardown.

> **隔离红线**：本技能所有启动、驱动、测试与清理操作必须作用于临时容器 `sidecar-verify-<RUN_ID>`、临时端口（默认 `13022`，脚本拒绝 `13021`）、隔离镜像标签 `tsp-free-data-sidecar:verify` 以及临时缓存 `/tmp/sidecar-verify-<RUN_ID>/cache`。**严禁停删、重启或写入线上 `free-data-sidecar`（`13021`）及 `/home/hurri/tsp-free-sidecar/cache`。**
>
> **盘后避坑窗口红线**：交易日北京时间 **15:00–15:35** 期间，线上会依次执行 TSP `15:02` 五档封板、Sidecar `15:06–15:20` 自动校准与 TSP `15:35` 盘后主同步。该窗口内**仅允许执行只读 `doctor --live`**，严禁重启容器、手动跑 `scripts/backfill_history.py`；脚本默认会拦截 `launch`、`doctor --run-id` 与 `drive`（`doctor --live` 与 `cleanup` 始终放行）。

## Launch

宿主机未安装 `docker compose`，统一通过辅助脚本用 `docker build` + `docker run` 拉起隔离实例（只读挂载 `/home/hurri/data:/tsp_data:ro`，读写挂载临时空 `/cache`）：

```bash
RUN_ID=$(.agents/skills/verify-sidecar/scripts/verify_sidecar.sh launch)
echo "RUN_ID=${RUN_ID}"
```

- 就绪判定：脚本轮询 `http://127.0.0.1:${VERIFY_PORT}/health` 直到返回 HTTP `200`、`status == "ok"` 且 `instruments.stocks > 0`（从空 `/cache` 自动加载只读维表并清理临时目录）。
- 可选环境变量：`RUN_ID`、`VERIFY_PORT`（默认 `13022`，严禁 `13021`）。
- 已有构建好的 `:verify` 镜像时可传 `--no-build` 跳过构建。
- 极端情况下若确实要在 15:00–15:35 窗口内仅拉起、体检或驱动隔离容器，须在对应子命令（`launch`、`doctor --run-id`、`drive`）显式加 `--allow-blackout-isolated`（仍绝不触碰线上容器）。

## Doctor

驱动任何特性前先执行只读体检，确认时间窗口、隔离挂载与离线单测全绿：

```bash
# 体检隔离验证容器（含容器状态、挂载源防误挂生产 /cache、/health、以及容器内 45 项离线单测）
.agents/skills/verify-sidecar/scripts/verify_sidecar.sh doctor --run-id "${RUN_ID}"

# 仅在盘后避坑窗口（15:00–15:35）或日常巡检时只读检查线上容器（不重启、不写入）
.agents/skills/verify-sidecar/scripts/verify_sidecar.sh doctor --live
```

## Drive

按 [features/README.md](./features/README.md) 的功能地图驱动真实 HTTP 端点。支持单项或一次性 `all`：

```bash
# 一次性跑完全部 5 项特性
.agents/skills/verify-sidecar/scripts/verify_sidecar.sh drive all --run-id "${RUN_ID}"

# 或按需单项驱动
.agents/skills/verify-sidecar/scripts/verify_sidecar.sh drive health --run-id "${RUN_ID}"
.agents/skills/verify-sidecar/scripts/verify_sidecar.sh drive daily --run-id "${RUN_ID}"
.agents/skills/verify-sidecar/scripts/verify_sidecar.sh drive minute --run-id "${RUN_ID}"
.agents/skills/verify-sidecar/scripts/verify_sidecar.sh drive depth5 --run-id "${RUN_ID}"
.agents/skills/verify-sidecar/scripts/verify_sidecar.sh drive tsp-connectivity --run-id "${RUN_ID}"
```

本机所有指向 `127.0.0.1` 的请求都必须绕过本地 `127.0.0.1:7890` 代理（脚本内部使用 `ProxyHandler({})` 与 `curl --noproxy '*'`）。

## Evidence

- 证据留存位置：`/tmp/sidecar-verify-evidence/${RUN_ID}/<feature>.json`（`cleanup` 绝不删除该目录）。
- 证明标准：
  - 必须走真实 HTTP 服务路径（`/health`、`/tsp/*`），并核验关键契约字段（如北交所 3 列成交额估算、标准交易时段、`depth5` 整型挂单量与无畸形半零档位、>10000 标的返回 `400`、`tsp` 跨容器直连 `200`）。
  - 每份 JSON 同时保存 `status`（`"pass"` / `"fail"`）、请求参数、响应摘要、断言结果（失败时含 `error`）及容器日志尾 10 行；`drive all` 会执行完所有特性后再汇总退出码，确保失败项同样留存证据。
  - **严禁**将 `/home/hurri/tsp-free-sidecar/.tsp_api_token` 内容打印或写入证据文件。
  - 离线单元测试（`doctor` 中执行的 45 项 `unittest`）不代替真实容器 HTTP 驱动；二者互为补充。

## Cleanup

无论验证成功还是失败，完成后**必须立即清理**临时验证容器与空缓存目录（避免空缓存容器在盘后 15:06 触发不必要的全市场后台校准）：

```bash
.agents/skills/verify-sidecar/scripts/verify_sidecar.sh cleanup --run-id "${RUN_ID}"
```

- 脚本仅按 `/tmp/sidecar-verify-${RUN_ID}/state.env` 中的精确 `CONTAINER_ID` 删除容器，且校验 `CONTAINER_ID` 实际容器名与 `CONTAINER_NAME`（`sidecar-verify-${RUN_ID}`）精确一致、`/cache` 挂载源非软链且 `realpath` 指向 `/tmp/sidecar-verify-*`（绝非生产 `cache/`），绝不误杀或清空线上 `free-data-sidecar`。
- 清理完成后脚本会自动 `ls -la /tmp/sidecar-verify-evidence/${RUN_ID}` 确认证据文件仍然留存。

## Helpers

- [scripts/verify_sidecar.sh](./scripts/verify_sidecar.sh)（已 `chmod +x`）：统一提供 `launch`、`doctor`、`drive`、`cleanup` 四个子命令，无额外依赖（依赖宿主机 `bash`、`docker`、`curl` 与 `python3`）。
