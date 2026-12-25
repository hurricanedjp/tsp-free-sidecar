# tsp-free-sidecar verification map

This directory is the maintained source for verifying the user-facing HTTP and cross-container behavior of `tsp-free-sidecar`. Read this index before driving the service, then follow the matching feature file.

## Baseline preconditions

- Work outside the weekday **15:00–15:35** (Asia/Shanghai) post-close blackout window, or run only read-only `doctor --live`.
- Launch an isolated container with `.agents/skills/verify-sidecar/scripts/verify_sidecar.sh launch` using an ephemeral port (default `13022`, never `13021`), isolated image tag `tsp-free-data-sidecar:verify`, and disposable cache `/tmp/sidecar-verify-<RUN_ID>/cache`.
- Mount `/home/hurri/data:/tsp_data:ro` read-only so instrument tables match production without modifying TSP data.
- Run `doctor --run-id <RUN_ID>` and confirm container status `running`, isolated `/cache` mount, `/health` `status == "ok"`, and `45` passing unit tests.
- Never stop, restart, or write to the live `free-data-sidecar` (`13021`) container or `/home/hurri/tsp-free-sidecar/cache`.

## Driving conventions

- Start every recipe from the launched isolated instance referenced by `RUN_ID`.
- Bypass the local `127.0.0.1:7890` proxy for all loopback requests (`curl --noproxy '*'` or `ProxyHandler({})`).
- Treat every command as literal and keep quoted arguments unchanged.
- Never echo or record the contents of `/home/hurri/tsp-free-sidecar/.tsp_api_token` in stdout or proof artifacts.
- Always run `cleanup --run-id <RUN_ID>` immediately after verification (especially after `15:06`, to prevent the empty cache container from starting a full-market background reconcile).

## Proof and skip reporting

- Capture HTTP status, request shape, row/symbol summary, contract assertions, and container log tail in `/tmp/sidecar-verify-evidence/<RUN_ID>/<feature>.json`.
- For cross-container checks, record the result executed inside `tsp` as well as any read-only TSP API status check.
- Report skipped checks with the exact command and reason (for example, missing `.tsp_api_token` or active 15:00–15:35 blackout window).
- Do not report a skipped endpoint as verified through a different endpoint.
- Keep `/tmp/sidecar-verify-evidence/<RUN_ID>/` intact after `cleanup`.

## Feature entry contract

Each feature file starts with an H1 title and one paragraph describing the observable behavior. It then uses exactly four H2 sections in this order.

1. `Sub-features` lists short IDs with one line for each behavior.
2. `How to get to it (user POV)` lists every user or caller entry point.
3. `Driving it with verify_sidecar.sh` starts with `Preconditions:` and uses labeled bullets pairing each action with its exact command and observable result.
4. `Gotchas` lists traps that can waste or invalidate a verification run.

## Features

- [Health and partition status](./health.md) covers `GET /health`, loaded instrument counts, active sources, and storage summary.
- [Daily K-lines](./daily.md) covers `POST /tsp/daily` across SH/SZ/BJ markets and the 10,000-symbol limit validation.
- [Minute K-lines](./minute.md) covers `POST /tsp/minute` for `1m` and `5m`, canonical trading hours, and BJ 3-column amount estimation.
- [Level-5 order book depth](./depth5.md) covers `POST /tsp/depth5`, `timestamp`, integer volumes, and limit-price zero-level rules.
- [TSP cross-container connectivity](./tsp-connectivity.md) covers read-only DNS/HTTP reachability from `tsp` over `tsp-net` and optional read-only TSP API status check.
