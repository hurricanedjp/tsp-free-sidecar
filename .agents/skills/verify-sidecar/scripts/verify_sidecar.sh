#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../../.." && pwd)"
PROD_CACHE_DIR="/home/hurri/tsp-free-sidecar/cache"
TSP_DATA_DIR="/home/hurri/data"
TSP_TOKEN_FILE="/home/hurri/tsp-free-sidecar/.tsp_api_token"
VERIFY_IMAGE="tsp-free-data-sidecar:verify"
EVIDENCE_BASE="/tmp/sidecar-verify-evidence"

die() {
  echo "ERROR: $*" >&2
  exit 1
}

bj_time_info() {
  python3 - <<'PY'
from datetime import datetime
from zoneinfo import ZoneInfo

now = datetime.now(ZoneInfo("Asia/Shanghai"))
hhmm = now.hour * 100 + now.minute
blackout = (now.weekday() < 5) and (1500 <= hhmm <= 1535)
print(f"{now.strftime('%Y-%m-%d %H:%M:%S %Z')}|{1 if blackout else 0}")
PY
}

check_blackout() {
  local allow_flag="${1:-0}"
  local info ts is_blackout
  info="$(bj_time_info)"
  ts="${info%%|*}"
  is_blackout="${info##*|}"
  echo "Beijing time: ${ts}" >&2
  if [[ "${is_blackout}" == "1" ]]; then
    if [[ "${allow_flag}" == "1" ]]; then
      echo "WARNING: 处于交易日 15:00-15:35 盘后避坑窗口，已显式传入 --allow-blackout-isolated（仅启动隔离容器，不触碰线上 free-data-sidecar）。" >&2
    else
      die "当前处于交易日 15:00-15:35 盘后避坑窗口，默认中止 launch/写操作；仅允许只读 'doctor --live'。"
    fi
  fi
}

validate_run_id() {
  local rid="${1:-}"
  [[ -n "${rid}" && "${rid}" != "." && "${rid}" != ".." && "${rid}" =~ ^[A-Za-z0-9._-]+$ ]] \
    || die "非法 RUN_ID: ${rid}"
}

validate_verify_port() {
  local port="${1:-}"
  [[ "${port}" =~ ^[0-9]+$ ]] || die "非法 VERIFY_PORT（须为纯数字）: ${port}"
  (( 10#${port} >= 1 && 10#${port} <= 65535 )) || die "VERIFY_PORT 超出范围 (1..65535): ${port}"
  (( 10#${port} != 13021 )) || die "拒绝使用线上端口 13021"
}

verify_isolated_container() {
  local cid="${1:-}"
  local cname="${2:-}"
  local cache_dir="${3:-}"
  [[ -n "${cid}" ]] || die "缺少 CONTAINER_ID"
  [[ "${cname}" == sidecar-verify-* ]] || die "拒绝操作非隔离容器: ${cname}"
  [[ -n "${cache_dir}" && ! -L "${cache_dir}" ]] || die "安全拦截: CACHE_DIR 为空或为软链: ${cache_dir}"

  local real_prod real_cache
  real_prod="$(realpath -m "${PROD_CACHE_DIR}")"
  real_cache="$(realpath -m "${cache_dir}")"
  [[ "${real_cache}" == /tmp/sidecar-verify-* ]] || die "安全拦截: CACHE_DIR 不在 /tmp/sidecar-verify-* 下: ${real_cache}"
  [[ "${real_cache}" != "${real_prod}" ]] || die "安全拦截: CACHE_DIR 指向生产缓存目录 ${real_prod}"

  local actual_name
  actual_name="$(docker inspect "${cid}" --format '{{.Name}}' 2>/dev/null | sed 's|^/||')"
  [[ -n "${actual_name}" ]] || die "无法读取容器名称: ${cid}"
  [[ "${actual_name}" == sidecar-verify-* && "${actual_name}" == "${cname}" ]] \
    || die "安全拦截: CONTAINER_ID(${cid:0:12}) 实际名称 '${actual_name}' 与预期 '${cname}' 不一致"

  local cache_src real_src
  cache_src="$(docker inspect "${cid}" --format '{{range .Mounts}}{{if eq .Destination "/cache"}}{{.Source}}{{end}}{{end}}' 2>/dev/null || true)"
  [[ -n "${cache_src}" && ! -L "${cache_src}" ]] || die "安全拦截: 容器 /cache 挂载源为空或为软链: ${cache_src}"
  real_src="$(realpath -m "${cache_src}")"
  [[ "${real_src}" == /tmp/sidecar-verify-* ]] || die "安全拦截: 容器 /cache 挂载源不在 /tmp/sidecar-verify-* 下: ${real_src}"
  [[ "${real_src}" != "${real_prod}" ]] || die "安全拦截: 验证容器挂载了生产缓存目录 ${real_prod}"
  [[ "${real_src}" == "${real_cache}" ]] || die "安全拦截: 挂载真实路径不匹配: ${real_src} != ${real_cache}"
}

load_state() {
  local run_id="$1"
  validate_run_id "${run_id}"
  local expected_scratch="/tmp/sidecar-verify-${run_id}"
  [[ ! -L "${expected_scratch}" && -d "${expected_scratch}" ]] || die "运行目录不存在或为软链: ${expected_scratch}"
  local state_file="${expected_scratch}/state.env"
  [[ ! -L "${state_file}" && -f "${state_file}" ]] || die "未找到运行状态文件或为软链: ${state_file}"
  # shellcheck disable=SC1090
  source "${state_file}"
  [[ -n "${CONTAINER_ID:-}" ]] || die "state.env 缺少 CONTAINER_ID"
  [[ "${CONTAINER_NAME:-}" == "sidecar-verify-${run_id}" ]] || die "拒绝操作非预期容器: ${CONTAINER_NAME:-}"
  validate_verify_port "${VERIFY_PORT:-}"
  [[ "${SCRATCH_DIR:-}" == "${expected_scratch}" ]] || die "SCRATCH_DIR 与预期不符: ${SCRATCH_DIR:-}"
  [[ "${CACHE_DIR:-}" == "${expected_scratch}/cache" && ! -L "${CACHE_DIR}" ]] \
    || die "CACHE_DIR 异常或为软链: ${CACHE_DIR:-}"
  local real_prod real_cache
  real_prod="$(realpath -m "${PROD_CACHE_DIR}")"
  real_cache="$(realpath -m "${CACHE_DIR}")"
  [[ "${real_cache}" != "${real_prod}" && "${real_cache}" == /tmp/sidecar-verify-* ]] \
    || die "安全拦截: CACHE_DIR 真实路径非法: ${real_cache}"
}

_LAUNCH_CID=""
_LAUNCH_SCRATCH=""
_LAUNCH_DONE=0

_launch_abort_cleanup() {
  local rc=$?
  if [[ "${_LAUNCH_DONE}" == "1" ]]; then
    return 0
  fi
  trap - EXIT INT TERM
  if [[ -n "${_LAUNCH_CID}" ]]; then
    echo "Aborted before launch ready; removing orphan container ${_LAUNCH_CID:0:12}..." >&2
    docker rm -f "${_LAUNCH_CID}" >/dev/null 2>&1 || true
  fi
  if [[ -n "${_LAUNCH_SCRATCH}" && "${_LAUNCH_SCRATCH}" == /tmp/sidecar-verify-* && ! -L "${_LAUNCH_SCRATCH}" ]]; then
    rm -rf "${_LAUNCH_SCRATCH}" >/dev/null 2>&1 || true
  fi
  exit "${rc}"
}

cmd_launch() {
  local no_build=0
  local allow_blackout=0
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --no-build) no_build=1; shift ;;
      --allow-blackout-isolated) allow_blackout=1; shift ;;
      *) die "未知参数: $1" ;;
    esac
  done

  check_blackout "${allow_blackout}"

  local run_id="${RUN_ID:-$(date +%Y%m%d-%H%M%S)-$$}"
  local verify_port="${VERIFY_PORT:-13022}"
  validate_run_id "${run_id}"
  validate_verify_port "${verify_port}"

  local container_name="sidecar-verify-${run_id}"
  local scratch_dir="/tmp/sidecar-verify-${run_id}"
  local cache_dir="${scratch_dir}/cache"
  local evidence_dir="${EVIDENCE_BASE}/${run_id}"

  [[ ! -e "${scratch_dir}" && ! -L "${scratch_dir}" ]] \
    || die "临时目录已存在或为软链，请更换 RUN_ID: ${scratch_dir}"

  _LAUNCH_CID=""
  _LAUNCH_SCRATCH="${scratch_dir}"
  _LAUNCH_DONE=0
  trap _launch_abort_cleanup EXIT INT TERM

  mkdir -p "${cache_dir}" "${evidence_dir}"

  if [[ "${no_build}" == "0" ]]; then
    echo "Building isolated verification image ${VERIFY_IMAGE}..." >&2
    docker build -t "${VERIFY_IMAGE}" "${REPO_ROOT}" >&2
  fi

  local container_id
  container_id="$(docker run -d \
    --name "${container_name}" \
    --memory 2g \
    --network tsp-net \
    -p "127.0.0.1:${verify_port}:3021" \
    -e TZ=Asia/Shanghai \
    -e SIDECAR_PORT=3021 \
    -e SIDECAR_CACHE_DIR=/cache \
    -e TSP_DATA_DIR=/tsp_data \
    -e FULL_MINUTE_RETENTION_DAYS=7 \
    -e AGGREGATOR_INTERVAL_SEC=10 \
    -e HTTPX_LOG_LEVEL=WARNING \
    -e HTTP_PROXY= -e HTTPS_PROXY= -e http_proxy= -e https_proxy= \
    -v "${cache_dir}:/cache" \
    -v "${TSP_DATA_DIR}:/tsp_data:ro" \
    "${VERIFY_IMAGE}")"
  _LAUNCH_CID="${container_id}"

  cat > "${scratch_dir}/state.env" <<EOF
RUN_ID=${run_id}
CONTAINER_ID=${container_id}
CONTAINER_NAME=${container_name}
VERIFY_PORT=${verify_port}
SCRATCH_DIR=${scratch_dir}
CACHE_DIR=${cache_dir}
EVIDENCE_DIR=${evidence_dir}
VERIFY_IMAGE=${VERIFY_IMAGE}
EOF

  local ready=0
  for _ in $(seq 1 25); do
    if python3 - "${verify_port}" <<'PY' >/dev/null 2>&1
import json, sys, urllib.request
port = sys.argv[1]
opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
with opener.open(f"http://127.0.0.1:{port}/health", timeout=2) as r:
    body = json.loads(r.read().decode())
assert r.status == 200 and body.get("status") == "ok"
inst = body.get("instruments") or {}
assert inst.get("stocks", 0) > 0
PY
    then
      ready=1
      break
    fi
    sleep 1
  done

  if [[ "${ready}" != "1" ]]; then
    echo "验证容器启动超时，日志如下：" >&2
    docker logs --tail=40 "${container_id}" >&2 || true
    die "验证容器未能进入可用状态"
  fi

  _LAUNCH_DONE=1
  trap - EXIT INT TERM

  echo "Launched isolated container: ${container_name} (${container_id:0:12}) at http://127.0.0.1:${verify_port}" >&2
  echo "Evidence dir: ${evidence_dir}" >&2
  echo "${run_id}"
}

cmd_doctor() {
  local mode=""
  local run_id=""
  local allow_blackout=0
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --live) mode="live"; shift ;;
      --run-id) run_id="$2"; mode="verify"; shift 2 ;;
      --allow-blackout-isolated) allow_blackout=1; shift ;;
      *) die "未知参数: $1" ;;
    esac
  done

  local info ts is_blackout
  info="$(bj_time_info)"
  ts="${info%%|*}"
  is_blackout="${info##*|}"
  echo "Beijing time: ${ts} (blackout_1500_1535=${is_blackout})"

  if [[ "${mode}" == "live" ]]; then
    echo "--- Read-only live doctor (no restarts, no writes) ---"
    docker ps --filter "name=^/free-data-sidecar$" --filter "name=^/tsp$" --format "table {{.Names}}\t{{.Image}}\t{{.Status}}\t{{.Ports}}"
    echo -n "tsp-net members: "
    docker network inspect tsp-net --format '{{range .Containers}}{{.Name}} {{end}}'
    curl --noproxy '*' -sS -m 5 "http://127.0.0.1:13021/health" | python3 -c '
import json, sys
b = json.load(sys.stdin)
print("live /health:", b.get("status"), "instruments=", b.get("instruments"), "storage=", b.get("storage"))
assert b.get("status") == "ok"
'
    return 0
  fi

  [[ -n "${run_id}" ]] || die "请指定 --run-id <id> 或 --live"
  check_blackout "${allow_blackout}"
  load_state "${run_id}"
  verify_isolated_container "${CONTAINER_ID}" "${CONTAINER_NAME}" "${CACHE_DIR}"

  local status image_id
  status="$(docker inspect "${CONTAINER_ID}" --format '{{.State.Status}}')"
  [[ "${status}" == "running" ]] || die "容器状态异常: ${status}"
  image_id="$(docker inspect "${CONTAINER_ID}" --format '{{.Image}}')"

  echo "Container: ${CONTAINER_NAME} (${CONTAINER_ID:0:12}) status=${status} image=${image_id:0:19}"
  echo "Port: 127.0.0.1:${VERIFY_PORT} -> 3021"
  echo "Cache mount (isolated): $(realpath -m "${CACHE_DIR}")"
  curl --noproxy '*' -sS -m 5 "http://127.0.0.1:${VERIFY_PORT}/health" | python3 -c '
import json, sys
b = json.load(sys.stdin)
print("verify /health:", b.get("status"), "instruments=", b.get("instruments"), "sources=", b.get("sources"))
assert b.get("status") == "ok"
assert (b.get("instruments") or {}).get("stocks", 0) > 0
'
  echo "Running isolated unittest suite inside ${CONTAINER_NAME}..."
  docker exec "${CONTAINER_NAME}" python -m unittest discover -s tests -v
}

cmd_drive() {
  local feature="${1:-}"
  shift || true
  local run_id=""
  local allow_blackout=0
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --run-id) run_id="$2"; shift 2 ;;
      --allow-blackout-isolated) allow_blackout=1; shift ;;
      *) die "未知参数: $1" ;;
    esac
  done
  [[ -n "${feature}" && -n "${run_id}" ]] || die "用法: drive <health|daily|minute|depth5|tsp-connectivity|all> --run-id <id> [--allow-blackout-isolated]"
  check_blackout "${allow_blackout}"
  load_state "${run_id}"
  verify_isolated_container "${CONTAINER_ID}" "${CONTAINER_NAME}" "${CACHE_DIR}"

  local features=("${feature}")
  if [[ "${feature}" == "all" ]]; then
    features=("health" "daily" "minute" "depth5" "tsp-connectivity")
  fi

  local drive_rc=0
  for feat in "${features[@]}"; do
    if ! python3 - "${feat}" "${VERIFY_PORT}" "${CONTAINER_NAME}" "${EVIDENCE_DIR}" "${TSP_TOKEN_FILE}" <<'PY'
import json
import pathlib
import subprocess
import sys
import urllib.error
import urllib.request
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

feat, port, cname, evidence_dir, token_file = sys.argv[1:6]
base = f"http://127.0.0.1:{port}"
ev_path = pathlib.Path(evidence_dir) / f"{feat}.json"
opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
now_bj = datetime.now(ZoneInfo("Asia/Shanghai"))
end_d = now_bj.strftime("%Y-%m-%d")
start_7d = (now_bj - timedelta(days=7)).strftime("%Y-%m-%d")
start_5d = (now_bj - timedelta(days=5)).strftime("%Y-%m-%d")

def http_json(method, url, payload=None, headers=None, timeout=25):
    data = json.dumps(payload).encode() if payload is not None else None
    req = urllib.request.Request(url, data=data, method=method, headers={"Content-Type": "application/json", **(headers or {})})
    try:
        with opener.open(req, timeout=timeout) as r:
            return r.status, json.loads(r.read().decode())
    except urllib.error.HTTPError as e:
        raw = e.read().decode(errors="replace")
        try:
            body = json.loads(raw)
        except Exception:
            body = raw
        return e.code, body

record = {
    "feature": feat,
    "status": "fail",
    "checked_at_bj": now_bj.isoformat(),
    "target_container": cname,
    "target_url": base,
    "checks": {},
}
failed_exc = None

try:
    if feat == "health":
        st, body = http_json("GET", f"{base}/health")
        inst = body.get("instruments") or {}
        sources = body.get("sources") or []
        assert st == 200, f"HTTP {st}"
        assert body.get("status") == "ok", body
        assert inst.get("stocks", 0) > 0 and inst.get("etfs", 0) > 0 and inst.get("indices", 0) > 0, inst
        assert all("baostock" not in s.lower() for s in sources), sources
        record["checks"] = {"http_status": st, "status": body.get("status"), "instruments": inst, "sources": sources, "storage": body.get("storage")}

    elif feat == "daily":
        payload = {"symbols": ["000001.SZ", "600519.SH", "920220.BJ"], "start_time": start_7d, "end_time": end_d}
        st, body = http_json("POST", f"{base}/tsp/daily", payload)
        rows = body.get("data", []) if isinstance(body, dict) else []
        syms = sorted({r.get("symbol") for r in rows})
        assert st == 200, f"HTTP {st}"
        assert set(payload["symbols"]).issubset(set(syms)), f"missing symbols: got {syms}"
        for r in rows[:5]:
            for k in ("symbol", "date", "open", "high", "low", "close", "volume"):
                assert r.get(k) is not None, f"missing {k} in {r}"

        bad_st, bad_body = http_json("POST", f"{base}/tsp/daily", {"symbols": ["000001.SZ"] * 10001})
        assert bad_st == 400, f"expected 400 for >10000 symbols, got {bad_st}: {bad_body}"
        record["checks"] = {
            "request": payload,
            "http_status": st,
            "row_count": len(rows),
            "symbols": syms,
            "sample": rows[0],
            "oversized_symbols_status": bad_st,
        }

    elif feat == "minute":
        p1 = {"symbols": ["000001.SZ", "920220.BJ"], "freq": "1m", "start_time": f"{start_5d} 09:30:00", "end_time": f"{end_d} 15:00:00"}
        st1, b1 = http_json("POST", f"{base}/tsp/minute", p1, timeout=30)
        r1 = b1.get("data", []) if isinstance(b1, dict) else []
        s1 = sorted({r.get("symbol") for r in r1})
        assert st1 == 200 and {"000001.SZ", "920220.BJ"}.issubset(set(s1)), f"1m failed: HTTP={st1} syms={s1}"
        bj_1m = [r for r in r1 if r.get("symbol") == "920220.BJ"]
        assert bj_1m and any((r.get("amount") or 0) > 0 for r in bj_1m), "BJ 1m amount estimation missing"
        for r in r1:
            t = r["datetime"][11:19]
            assert ("09:31:00" <= t <= "11:30:00") or ("13:01:00" <= t <= "15:00:00"), f"out-of-session bar: {r}"

        p5 = {"symbols": ["000001.SZ", "920220.BJ"], "freq": "5m", "start_time": f"{start_5d} 09:30:00", "end_time": f"{end_d} 15:00:00"}
        st5, b5 = http_json("POST", f"{base}/tsp/minute", p5, timeout=30)
        r5 = b5.get("data", []) if isinstance(b5, dict) else []
        s5 = sorted({r.get("symbol") for r in r5})
        assert st5 == 200 and {"000001.SZ", "920220.BJ"}.issubset(set(s5)), f"5m failed: HTTP={st5} syms={s5}"
        record["checks"] = {
            "minute_1m": {"http_status": st1, "row_count": len(r1), "symbols": s1, "bj_sample": bj_1m[-1]},
            "minute_5m": {"http_status": st5, "row_count": len(r5), "symbols": s5, "sample": r5[-1]},
        }

    elif feat == "depth5":
        payload = {"symbols": ["000001.SZ", "600519.SH"]}
        st, body = http_json("POST", f"{base}/tsp/depth5", payload)
        rows = body.get("data", []) if isinstance(body, dict) else []
        assert st == 200 and len(rows) == 2, f"depth5 failed: HTTP={st} len={len(rows)}"
        timestamps_present = 0
        for r in rows:
            ts = r.get("timestamp")
            if ts is not None:
                assert isinstance(ts, int) and not isinstance(ts, bool) and ts > 0, f"bad timestamp in {r}"
                timestamps_present += 1
            for side_name in ("bids", "asks"):
                for lvl in r.get(side_name) or []:
                    assert len(lvl) == 2 and isinstance(lvl[1], int), f"bad {side_name} level: {lvl}"
                    p, v = lvl
                    assert (p > 0 and v > 0) or (p == 0 and v == 0), f"malformed half-zero {side_name} level: {lvl}"
        record["checks"] = {"http_status": st, "row_count": len(rows), "timestamps_present": timestamps_present, "rows": rows}

    elif feat == "tsp-connectivity":
        proc = subprocess.run(
            ["docker", "exec", "tsp", "python", "-c",
             f"import json, urllib.request; r = urllib.request.urlopen('http://{cname}:3021/health', timeout=5); b = json.loads(r.read().decode()); print(json.dumps({{'http_status': r.status, 'status': b.get('status'), 'stocks': (b.get('instruments') or {{}}).get('stocks')}}))"],
            capture_output=True, text=True, check=True,
        )
        cross_res = json.loads(proc.stdout.strip())
        assert cross_res["http_status"] == 200 and cross_res["status"] == "ok", cross_res

        tsp_api_check = {"skipped": True, "reason": "token file not found"}
        tp = pathlib.Path(token_file)
        if tp.exists():
            token = tp.read_text(encoding="utf-8").strip()
            tst, tbody = http_json("GET", "http://127.0.0.1:3018/api/intraday/status", headers={"Authorization": f"Bearer {token}"})
            assert tst == 200, f"TSP /api/intraday/status HTTP {tst}"
            tsp_api_check = {"http_status": tst, "enabled": tbody.get("enabled"), "running": tbody.get("running"), "symbol_count": tbody.get("symbol_count")}
        record["checks"] = {"cross_container_health": cross_res, "tsp_readonly_api": tsp_api_check}

    else:
        raise ValueError(f"未知 feature: {feat}")

    record["status"] = "pass"
except BaseException as exc:
    failed_exc = exc
    record["status"] = "fail"
    record["error"] = f"{type(exc).__name__}: {exc}"
finally:
    try:
        logs = subprocess.run(["docker", "logs", "--tail=10", cname], capture_output=True, text=True)
        record["container_logs_tail"] = (logs.stdout + logs.stderr).strip().splitlines()[-10:]
    except Exception as log_exc:
        record["container_logs_tail"] = [f"failed to fetch logs: {log_exc}"]
    ev_path.parent.mkdir(parents=True, exist_ok=True)
    ev_path.write_text(json.dumps(record, ensure_ascii=False, indent=2), encoding="utf-8")

if failed_exc is not None:
    print(f"FAIL [{feat}] -> {ev_path}: {record['error']}", file=sys.stderr)
    sys.exit(1)
print(f"PASS [{feat}] -> {ev_path}")
PY
    then
      drive_rc=1
    fi
  done
  return "${drive_rc}"
}

cmd_cleanup() {
  local run_id=""
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --run-id) run_id="$2"; shift 2 ;;
      *) die "未知参数: $1" ;;
    esac
  done
  [[ -n "${run_id}" ]] || die "用法: cleanup --run-id <id>"
  load_state "${run_id}"

  if docker inspect "${CONTAINER_ID}" >/dev/null 2>&1; then
    verify_isolated_container "${CONTAINER_ID}" "${CONTAINER_NAME}" "${CACHE_DIR}"
    docker exec "${CONTAINER_ID}" sh -c 'rm -rf /cache/* /cache/.[!.]* /cache/..?*' >/dev/null 2>&1 || true
    docker rm -f "${CONTAINER_ID}" >/dev/null
  fi
  if [[ "${SCRATCH_DIR}" == /tmp/sidecar-verify-* && ! -L "${SCRATCH_DIR}" ]]; then
    rm -rf "${SCRATCH_DIR}"
  fi
  echo "Cleaned up container ${CONTAINER_NAME} (${CONTAINER_ID:0:12}) and scratch dir ${SCRATCH_DIR}"
  echo "Preserved evidence dir ${EVIDENCE_DIR}:"
  ls -la "${EVIDENCE_DIR}"
}

subcmd="${1:-}"
shift || true
case "${subcmd}" in
  launch) cmd_launch "$@" ;;
  doctor) cmd_doctor "$@" ;;
  drive) cmd_drive "$@" ;;
  cleanup) cmd_cleanup "$@" ;;
  *) die "用法: $0 <launch|doctor|drive|cleanup> ..." ;;
esac
