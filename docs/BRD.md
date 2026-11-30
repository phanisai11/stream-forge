# BRD — stream-forge

## 1. Business problem

Agent products live or die on perceived latency: users watch tokens
appear, tool calls execute visibly, and dashboards update live. But
naive streaming breaks in production — slow clients OOM the server,
dropped connections lose context, and "is it fast?" has no numbers.
This project builds the real-time substrate: a typed event protocol,
backpressure, resumability, auth, a live dashboard, and latency metrics.

## 2. Objectives

- **BO-1**: Stream agent execution as typed events — tokens, tool calls
  (with streamed args), results, metrics — not opaque blobs.
- **BO-2**: Survive slow consumers — bounded queues + lagged notices +
  replay-based resume instead of memory blowups or silent loss.
- **BO-3**: Multi-client fanout — one run, N live viewers.
- **BO-4**: Prove latency — TTFT/e2e/tokens-per-sec per run, p50/p95
  across runs.
- **BO-5**: Ship a product surface — embedded dashboard over the same
  feed a real client would use.

## 3. Scope

**In**: WS server (websockets lib), event protocol + replay buffer,
streaming agent runtime (pluggable reasoner + tools), backpressure,
auth, heartbeat, run registry, metrics hub, embedded dashboard, CLI
(run/bench/serve), tests with real WS clients.

**Out**: horizontal scaling (Redis fanout), TLS termination, binary
frames, exactly-once semantics, real LLM integration (seam provided).

## 4. Success criteria

- `serve` + real WS client: full event sequence received in order.
- Slow consumer gets `lagged` notice; `resume` replays missed events.
- Bad token rejected; dashboard renders live feed; `/api/runs` lists runs.
- `bench` reports ttft/e2e percentiles.
- 16 tests green.

## 5. Risks

| Risk | Mitigation |
|---|---|
| Unbounded queues OOM server | bounded queue + lagged + resume |
| Event loss on disconnect | replay buffer + last_id resume |
| Auth bypass | token checked before handler loop |
| Demo reasoner looks fake | reason_stream is a documented seam — swap for LLM SSE |
