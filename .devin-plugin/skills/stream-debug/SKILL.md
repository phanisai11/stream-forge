# stream-debug

Debug stream-forge issues.

- Client sees no events → check auth token, run_id subscription, and
  that `start` was sent (events only flow to subscribers of that run).
- Client misses events → use `resume` with last seen event id; check
  replay buffer capacity (500/run default).
- Server memory growing → a consumer isn't draining; look for `lagged`
  notices and queue_size setting.
- Latency questions → read the `metric` event (ttft_ms, e2e_ms, tokens)
  or run `bench` for p50/p95.
- Order matters: ids are monotonic — a gap means dropped/lost events.
