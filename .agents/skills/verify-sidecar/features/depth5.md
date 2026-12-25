# Level-5 order book depth

Depth5 exposes five-level bid/ask snapshots with quote timestamps, integer order-book volumes, and preserved limit-price zero levels while rejecting malformed half-zero entries.

## Sub-features

- `depth5-basic` returns HTTP `200` with one record per requested liquid symbol (`000001.SZ`, `600519.SH`).
- `depth5-timestamp` includes a positive-integer Beijing-time epoch millisecond `timestamp` whenever upstream provides a valid timestamp (optional per `app/router_service.py`).
- `depth5-level-contract` guarantees every bid/ask volume is an `int` and every level satisfies `(price > 0 and vol > 0)` or `(price == 0 and vol == 0)`.

## How to get to it (user POV)

- Send `POST http://127.0.0.1:<port>/tsp/depth5` with JSON `{"symbols": ["000001.SZ", "600519.SH"]}`.
- Consumed automatically by TSP at `15:02` on trading days to seal limit-up / limit-down depth snapshots.

## Driving it with verify_sidecar.sh

Preconditions:

- Isolated verification container is healthy (`doctor --run-id "${RUN_ID}"` passed).
- Outbound HTTPS access to Tencent snapshot endpoint (`qt.gtimg.cn`) is available.

- **Drive depth5 endpoint.** Run `.agents/skills/verify-sidecar/scripts/verify_sidecar.sh drive depth5 --run-id "${RUN_ID}"`. Command prints `PASS [depth5] -> /tmp/sidecar-verify-evidence/${RUN_ID}/depth5.json` with exit code `0`.
- **Inspect proof artifact.** Read `/tmp/sidecar-verify-evidence/${RUN_ID}/depth5.json`. Confirm `http_status == 200`, `row_count == 2`, any present `timestamp` is a positive integer (`timestamps_present` recorded), integer volumes, and no half-zero `(p > 0, v == 0)` levels.

## Gotchas

- Off-hours or non-limit-up stocks may have all 5 non-zero levels; the live drive asserts the invariant against real quotes, while synthetic limit-up `[0.0, 0]` and malformed `(p > 0, v == 0)` cases are covered by `tests/test_parsers_and_symbols.py` run inside `doctor`.
- Never alter `depth5` parsing to backfill empty missing levels with `0.0`.
