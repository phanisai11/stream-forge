# stream-forge

Real-time streaming agent runtime: WebSocket event protocol, token +
tool-call streaming, bounded-queue backpressure, resumable feeds,
optional auth, live HTML dashboard, and latency NFR metrics.

## Quickstart

```bash
python -m venv .venv   # zero runtime dependencies — RFC 6455 is hand-rolled in src/streamforge/wsproto.py
PYTHONPATH=src .venv/bin/python -m streamforge run "Investigate payment-api 502s"

PYTHONPATH=src .venv/bin/python -m streamforge serve --ws-port 8765 --http-port 8080
# WS feed → ws://127.0.0.1:8765/ws     Dashboard → http://127.0.0.1:8080/
```

Client messages (JSON): `{"type":"start","task":"..."}` ·
`{"type":"subscribe","run":"RID"}` · `{"type":"resume","run":"RID","last_id":N}` ·
`{"type":"ping"}`

Server events: `run_start · status · token · tool_call_start ·
tool_call_delta · tool_call_end · tool_result · metric · run_end · error ·
heartbeat · lagged`

## Design points that matter in production

- **Backpressure**: every connection has a bounded `asyncio.Queue`
  (`--queue-size`). Slow consumers get a `lagged` notice instead of
  unbounded memory growth; missed events are recoverable via `resume`.
- **Resumability**: per-run `ReplayBuffer` ring (500 events) + monotonic
  event IDs → `last_id`-based catch-up, the same pattern as SSE
  `Last-Event-ID`.
- **Fanout**: one agent run broadcasts to N subscribers (dashboard +
  API clients + auditors) with a single execution.
- **Auth**: token via `?token=` or `x-auth-token` header; rejected
  connections close before any events flow.
- **Heartbeats**: WS ping/pong (20s) + app-level `ping`/`pong`.
- **Latency NFRs**: every run emits a `metric` event — TTFT, e2e, token
  count; `bench` aggregates p50/p95 across runs.

## Verified

- `run` headless: 499-token narrative + 3 streamed tool calls + metrics.
- `serve`: real WS client received 532 events; dashboard + `/api/runs`
  live; auth rejects bad tokens; resume replays missed events.
- 23 tests including live WS roundtrips on ephemeral ports, RFC 6455 codec unit tests, and LLM adapter coverage.

## Production mapping

| Here | Production |
|---|---|
| wsproto.py (hand-rolled RFC 6455) | API Gateway WebSocket / Socket.IO / Ably |
| llm.py SSE adapters | Anthropic / OpenAI-compatible / **OpenRouter** streaming APIs |
| token_delay demo | real LLM stream (Anthropic/OpenAI SSE) |
| demo_tools | MCP tools via mcp-tool-gateway |
| ReplayBuffer | Redis Streams / Kafka compacted topics |
| dashboard SPA | React + SSE/WS client |
| MetricsHub | Prometheus histograms + Grafana |
