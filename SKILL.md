# stream-forge

Real-time streaming agent runtime: WS protocol, backpressure, resume,
auth, dashboard, latency metrics.

## Commands

```bash
PYTHONPATH=src .venv/bin/python -m streamforge run "<task>" [--json]
PYTHONPATH=src .venv/bin/python -m streamforge bench -n 10
PYTHONPATH=src .venv/bin/python -m streamforge serve [--token T] [--queue-size N]
PYTHONPATH=src .venv/bin/python -m pytest tests -q
```

## Protocol

Client → `{"type":"start"|"subscribe"|"resume"|"ping"}`;
server → Event JSON `{v,id,type,ts,run,data}`.
Resume: `{"type":"resume","run":"RID","last_id":N}` replays missed.

## Invariants

- Bounded per-connection queues; overflow → `lagged` + resume path.
- Every run ends with `run_end` (done|error) — terminal event guaranteed.
- Auth precedes the message loop.
- `reason_stream` is the LLM seam — AsyncIterator[str] in, token events out.
