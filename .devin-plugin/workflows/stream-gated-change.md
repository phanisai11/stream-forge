# stream-gated-change

Before shipping a protocol/agent change:

1. `pytest tests -q` — all 16 must pass incl. live WS tests.
2. `serve` smoke: start, connect a WS client, run one task, confirm
   run_start→…→run_end ordering and a metric event.
3. If protocol changed: verify resume still replays (last_id catch-up).
4. If backpressure changed: verify lagged path with tiny --queue-size.
5. Dashboard still renders: open / and confirm feed populates.
