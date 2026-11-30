# PRD — stream-forge v1.0

## 1. Architecture

```
client ──WS──► StreamServer._handler
   start ──► _run_task ──► StreamingAgent.run() ──► AsyncIterator[Event]
                              │ reason_stream(prompt, ctx) → tokens
                              │ [[TOOL:name {json}]] → tool events
   subscribe/resume ──► ReplayBuffer.since(run, last_id)
   every event ──► fanout to _subs[run] via bounded Connection.queue
                              │
DashboardServer (HTTP) ──► embedded SPA + /api/runs + /api/metrics
```

## 2. Modules

| Module | Responsibility |
|---|---|
| `protocol.py` | Event schema (v/id/type/ts/run/data), ReplayBuffer, RunRegistry |
| `agent.py` | StreamingAgent: reason stream → token events; tool markers → call/delta/end/result events; error path |
| `server.py` | WS endpoint, auth, Connection (bounded queue + writer task), fanout, heartbeat, resume |
| `metrics.py` | RunMetrics (ttft/gaps/e2e/tok-s), MetricsHub aggregates |
| `dashboard.py` | stdlib HTTP: SPA page, /api/runs, /api/metrics, /healthz |
| `cli.py` | run / bench / serve |

## 3. Requirements

- **FR-1** Events are self-describing JSON with monotonic per-process ids.
- **FR-2** Every connection has a bounded outbound queue; overflow →
  `lagged` notice (never unbounded buffering).
- **FR-3** `resume`/`subscribe` replays events with id > last_id from the
  per-run ring buffer, then streams live.
- **FR-4** Auth token via query param or header; failure closes pre-loop.
- **FR-5** Agent emits metric event per run (ttft/e2e/tokens); bench
  aggregates p50/p95.
- **FR-6** Dashboard is dependency-free HTML+JS over the same WS feed.

## 4. NFR

- **Latency**: TTFT measured from run start to first token event; demo
  ~1.5ms; real LLM adds network+TTFT of provider.
- **Memory**: O(queue_size × conns) bounded; replay buffer O(runs × 500).
- **Throughput**: single asyncio loop; fanout is O(subscribers) per event.
- **Reliability**: WS ping/pong 20s; app ping/pong; writer-task isolation
  per connection (one slow client can't block others' queues — each has
  its own queue; a blocked ws.send only stalls that client).

## 5. Production mapping

| Component | Production analogue |
|---|---|
| event types | Vercel AI SDK data stream / LangGraph stream modes |
| ReplayBuffer | Redis Streams consumer groups / Kafka offsets |
| Connection.queue | socket backpressure + client-side buffer limits |
| fanout | pub/sub (Redis/Ably) for multi-instance |
| MetricsHub | Prometheus + Grafana dashboards |
| reason_stream seam | Anthropic/OpenAI streaming SSE adapter |
