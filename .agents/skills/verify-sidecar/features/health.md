# Health and partition status

Health exposes service readiness, configured upstream sources, loaded instrument table counts, storage usage, and daily 1m partition health.

## Sub-features

- `health-ready` returns HTTP `200` and `status == "ok"` once the service and instrument tables finish loading.
- `health-sources` lists active free sources without retired Baostock.
- `health-instruments` reports non-zero counts for `stocks`, `etfs`, and `indices` loaded from `/tsp_data:ro`.
- `health-live-readonly` inspects the live production `free-data-sidecar` (`13021`) safely during the 15:00–15:35 blackout window.

## How to get to it (user POV)

- Call `GET http://127.0.0.1:<port>/health` from the host (with `--noproxy '*'`).
- Call `GET http://free-data-sidecar:3021/health` from another container on `tsp-net`.
- Run `.agents/skills/verify-sidecar/scripts/verify_sidecar.sh doctor --live` for read-only production status.

## Driving it with verify_sidecar.sh

Preconditions:

- Isolated verification container is running via `launch` with a valid `RUN_ID`.
- `/home/hurri/data` is mounted read-only at `/tsp_data:ro`.

- **Drive health endpoint.** Run `.agents/skills/verify-sidecar/scripts/verify_sidecar.sh drive health --run-id "${RUN_ID}"`. Command prints `PASS [health] -> /tmp/sidecar-verify-evidence/${RUN_ID}/health.json` with exit code `0`.
- **Inspect proof artifact.** Read `/tmp/sidecar-verify-evidence/${RUN_ID}/health.json`. Verify `http_status == 200`, `status == "ok"`, `stocks > 0`, `etfs > 0`, `indices > 0`, and no `baostock` entry in `sources`.
- **Live read-only check (optional).** Run `.agents/skills/verify-sidecar/scripts/verify_sidecar.sh doctor --live`. Prints `live /health: ok` and `tsp-net` membership without restarting or writing.

## Gotchas

- An empty isolated `/cache` legitimately reports `daily_1m_files: 0` and `finalized_days_count: 0`. Do not compare those counts against live production (`13021`).
- Calling `http://127.0.0.1:13022/health` without `--noproxy '*'` may be intercepted by the local `127.0.0.1:7890` proxy.
- On weekdays `15:00–15:35`, run only `doctor --live` rather than launching or restarting containers.
