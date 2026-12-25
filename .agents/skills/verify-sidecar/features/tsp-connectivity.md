# TSP cross-container connectivity

Verifies read-only Docker DNS and HTTP reachability from the running `tsp` container to the isolated verification container over `tsp-net`, plus an optional read-only status probe against TSP's own HTTP API.

## Sub-features

- `tsp-dns-health` calls `http://sidecar-verify-<RUN_ID>:3021/health` from inside `tsp` and asserts HTTP `200`, `status == "ok"`, and loaded `stocks > 0`.
- `tsp-api-readonly` optionally checks `GET http://127.0.0.1:3018/api/intraday/status` with the Bearer token from `/home/hurri/tsp-free-sidecar/.tsp_api_token` without leaking the token.

## How to get to it (user POV)

- Executed inside the `tsp` container on bridge network `tsp-net` (`docker exec tsp python ...`).
- Read-only status endpoint exposed by TSP at `http://127.0.0.1:3018/api/intraday/status`.

## Driving it with verify_sidecar.sh

Preconditions:

- Both `tsp` and `sidecar-verify-<RUN_ID>` are attached to Docker network `tsp-net`.
- `doctor --run-id "${RUN_ID}"` has passed.

- **Drive connectivity check.** Run `.agents/skills/verify-sidecar/scripts/verify_sidecar.sh drive tsp-connectivity --run-id "${RUN_ID}"`. Command prints `PASS [tsp-connectivity] -> /tmp/sidecar-verify-evidence/${RUN_ID}/tsp-connectivity.json` with exit code `0`.
- **Inspect proof artifact.** Read `/tmp/sidecar-verify-evidence/${RUN_ID}/tsp-connectivity.json`. Verify `cross_container_health.http_status == 200`, `cross_container_health.status == "ok"`, and `tsp_readonly_api.http_status == 200` (or `skipped: true` if no token file exists).

## Gotchas

- This check intentionally targets `http://sidecar-verify-<RUN_ID>:3021/health` rather than changing TSP's live provider configuration in `/home/hurri/data/user_data/preferences.json`.
- If `.tsp_api_token` is present, the script reads it only in memory and never prints or writes it into the JSON evidence file.
- If `tsp` is temporarily stopped or missing from `tsp-net`, report the check as blocked rather than restarting `tsp` during verification.
