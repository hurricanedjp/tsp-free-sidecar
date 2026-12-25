# Minute K-lines

Minute K-lines serve `1m` and `5m` bars across Shenzhen and Beijing exchanges, enforce canonical A-share trading session timestamps, and synthesize Beijing exchange turnover amount when Tencent returns 3 columns.

## Sub-features

- `minute-1m` returns `1m` bars for both `000001.SZ` and `920220.BJ` within canonical trading hours (`09:31:00–11:30:00`, `13:01:00–15:00:00`).
- `minute-bj-amount` confirms `920220.BJ` `1m` bars carry positive `amount` estimated from `delta_vol * 100 * price`.
- `minute-5m` returns `5m` bars for both `000001.SZ` and `920220.BJ` from multi-period upstream sources.

## How to get to it (user POV)

- Send `POST http://127.0.0.1:<port>/tsp/minute` with `{"symbols": [...], "freq": "1m"|"5m", "start_time": "...", "end_time": "..."}`.
- Access indirectly through TSP (`GET http://127.0.0.1:3018/api/kline/minute?symbol=920220.BJ&period=1m`).

## Driving it with verify_sidecar.sh

Preconditions:

- Isolated verification container is healthy (`doctor --run-id "${RUN_ID}"` passed).
- Outbound HTTPS access to Tencent and Sina endpoints is available from the container.

- **Drive minute endpoint.** Run `.agents/skills/verify-sidecar/scripts/verify_sidecar.sh drive minute --run-id "${RUN_ID}"`. Command prints `PASS [minute] -> /tmp/sidecar-verify-evidence/${RUN_ID}/minute.json` with exit code `0`.
- **Inspect proof artifact.** Read `/tmp/sidecar-verify-evidence/${RUN_ID}/minute.json`. Verify both `minute_1m` and `minute_5m` returned HTTP `200` with `["000001.SZ", "920220.BJ"]`, and `minute_1m.bj_sample` has `datetime` inside canonical trading hours and positive `amount`.

## Gotchas

- Because the isolated container starts with an empty `/cache`, `1m` requests hit Tencent directly (up to 5 recent trading days) and write per-symbol caches only inside `/tmp/sidecar-verify-<RUN_ID>/cache`.
- During weekday post-close hours (`>= 15:06`), an empty `/cache` may prompt the container's background loop to start reconciling; run `cleanup` promptly once `drive` finishes.
- Sina multi-period volume is reported in shares and converted to lots (`÷ 100`) by Sidecar; `5m` results may also fallback to Tencent `mkline` where `amount` can be `None`.
