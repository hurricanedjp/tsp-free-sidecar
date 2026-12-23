#!/usr/bin/env bash
set -euo pipefail

docker network create tsp-net >/dev/null 2>&1 || true
docker network connect tsp-net tsp >/dev/null 2>&1 || echo "tsp 已在 tsp-net 中或暂未启动"
docker network connect tsp-net free-data-sidecar >/dev/null 2>&1 || echo "free-data-sidecar 已在 tsp-net 中或暂未启动"
echo "tsp-net 网络连通性已确保。"
