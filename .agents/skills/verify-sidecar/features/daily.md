# Daily K-lines

Daily K-lines serve unadjusted A-share daily OHLCV bars across Shanghai, Shenzhen, and Beijing exchanges, while enforcing the per-request symbol limit at the HTTP boundary.

## Sub-features

- `daily-tri-market` returns daily bars for `000001.SZ`, `600519.SH`, and `920220.BJ` over a recent 7-day window.
- `daily-schema` includes non-null `symbol`, `date`, `open`, `high`, `low`, `close`, and `volume` fields on returned rows.
- `daily-limit-guard` rejects requests with more than `10,000` symbols with HTTP `400`.

## How to get to it (user POV)

- Send `POST http://127.0.0.1:<port>/tsp/daily` with JSON `{"symbols": [...], "start_time": "YYYY-MM-DD", "end_time": "YYYY-MM-DD"}`.
- Access indirectly through TSP (`GET http://127.0.0.1:3018/api/kline/daily`) when `daily_data_provider` is `free_minute_sidecar`.

## Driving it with verify_sidecar.sh

Preconditions:

- Isolated verification container is healthy (`doctor --run-id "${RUN_ID}"` passed).
- Outbound HTTPS access to Tencent quote/kline endpoints is available from the container (with `trust_env=False`).

- **Drive daily endpoint.** Run `.agents/skills/verify-sidecar/scripts/verify_sidecar.sh drive daily --run-id "${RUN_ID}"`. Command prints `PASS [daily] -> /tmp/sidecar-verify-evidence/${RUN_ID}/daily.json` with exit code `0`.
- **Inspect proof artifact.** Read `/tmp/sidecar-verify-evidence/${RUN_ID}/daily.json`. Confirm `http_status == 200`, `symbols` contains all three markets (`000001.SZ`, `600519.SH`, `920220.BJ`), `sample` contains valid OHLCV fields, and `oversized_symbols_status == 400`.

## Gotchas

- `start_time` / `end_time` span 7 calendar days so weekends and short holidays still contain at least one trading day.
- Daily bars returned by Sidecar are unadjusted; TSP applies `fuyao` adjustment factors downstream.
- Do not test with suspended or delisted symbols when asserting non-empty rows.
