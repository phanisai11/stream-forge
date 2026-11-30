# PRD — stream-forge v1.1

**Version**: 1.1 · **Status**: implemented · **Stack**: Python 3.10+, asyncio — **zero runtime dependencies** (RFC 6455 hand-rolled)

---

## 1. Product definition

stream-forge is a **real-time agent event backbone**: agents emit typed
events; clients subscribe, resume, and render — with backpressure,
authentication, fanout, and latency measurement built in. The demo agent
is deterministic so the entire pipeline is testable offline; the
`reason_stream` seam is where a production LLM plugs in unchanged.

## 2. Architecture

```
            ┌──────────────────── StreamServer ────────────────────┐
 client ───►│ wsproto.handshake (HTTP Upgrade)                        │
            │   └─ StreamServer._handler                              │
  WS/JSON   │   ├─ auth check (token) → close 4001                 │
            │   ├─ Connection{bounded queue, writer task}           │
            │   ├─ start → _run_task → agent.run() → events        │
            │   ├─ subscribe/resume → replay.since(run,last_id)    │
            │   └─ fanout: _subs[run] → conn.offer(payload)        │
            └──────────────────────────────────────────────────────┘
                     │                            │
              StreamingAgent                ReplayBuffer
              reason_stream→tokens          per-run ring (500)
              tools→call/delta/end/result   RunRegistry→/api/runs
                     │                            │
              MetricsHub (ttft/e2e/pct)   DashboardServer (HTTP)
                                            SPA + /api/runs + /api/metrics
```

## 3. Functional requirements

### FR-1 Protocol (`protocol.py`)
- Event = `{v:1, id:monotonic, type, ts:ISO, run, data}` JSON text frame.
- Types: run_start, status, token, tool_call_start, tool_call_delta,
  tool_call_end, tool_result, run_end, error, metric, heartbeat,
  lagged, pong, resumed (control msgs are plain JSON, not Events).
- ReplayBuffer: per-run ring (capacity 500), `since(run,last_id)`,
  `latest_id(run)`.
- RunRegistry: id/task/status/started_at/ended_at/events count.

### FR-2a Protocol codec (`wsproto.py`) — zero-dependency RFC 6455
- HTTP/1.1 Upgrade handshake: request-line/header parse, method+Upgrade+
  Connection+Key+Version validation, `Sec-WebSocket-Accept` =
  base64(SHA1(key+GUID)) per RFC 6455 §4.1; optional subprotocol echo.
- Frame codec both directions: FIN/RSV/opcode, 7/16/64-bit lengths,
  **client→server masking enforced** (unmasked → protocol error),
  server→client unmasked enforced, 1 MiB payload cap.
- Opcodes: text(1)/binary(2)/close(8)/ping(9)/pong(10) + continuation(0);
  fragmentation reassembly with `MAX_PAYLOAD` bound across fragments.
- Control handling: ping→pong echo (payload preserved ≤125B),
  close→echo close frame + `closed` flag, RSV/unknown-opcode rejection.
- `client_connect()` helper = same codec masked for tests — the codec is
  exercised symmetrically, not mocked.

### FR-2 Agent (`agent.py`)
- `reason_stream(prompt, ctx) -> AsyncIterator[str]` — the LLM seam.
- Narrative tool markers `[[TOOL:name {json}]]` → tool_call_start,
  streamed tool_call_delta (8-char chunks), tool_call_end, tool_result.
- Unknown tool → tool_result.error, run continues.
- Reasoner exception → error event + run_end(status=error) — terminal
  guarantee holds on failure.
- metric event before run_end: ttft_ms, e2e_ms, tokens.

### FR-3 Server (`server.py`) — raw asyncio streams
- `asyncio.start_server` → `handshake()` → `WSConnection`; no framework.
- Auth: `?token=` or `x-auth-token` header vs configured token; mismatch
  → WS close(4001) before message loop.
- Messages: start / subscribe / resume / ping.
- Connection: `queue=maxsize` asyncio.Queue; `offer()` non-blocking →
  False increments dropped; writer task drains queue→ws.send.
- `close()`: cancel writer, make room, put sentinel — cannot deadlock
  on saturated queue (regression-tested).
- Fanout: `_subs[run_id]` set; each event → offer to all subscribers;
  full queue → `lagged` notice (itself via offer, best-effort).

### FR-3b LLM adapters (`llm.py`)
- `anthropic_stream(model, system)` → Messages API SSE; text deltas via
  `content_block_delta` events. Key: arg or `ANTHROPIC_API_KEY`.
- `openai_compatible_stream(model, base_url)` → any `/chat/completions`
  SSE endpoint (OpenAI, Azure/LiteLLM, Ollama, vLLM). Key:
  `OPENAI_API_KEY`/`OPENAI_BASE_URL`.
- `openrouter_stream(model)` → OpenRouter (`OPENROUTER_API_KEY`), one key
  for hundreds of models; attribution headers set.
- Blocking SSE read runs in a daemon thread → `queue.Queue` →
  `run_in_executor` bridge → `AsyncIterator[str]`. Errors surface as
  exceptions mid-stream (never silent truncation).
- `reason_stream_from_env()` picks provider by env; `--llm auto` uses it.
- Adapters yield plain strings → plug into `StreamingAgent` unchanged.

### FR-4 Metrics (`metrics.py`)
- RunMetrics: ttft (first token), token count, tool_calls, e2e,
  gap percentiles (p50/p95/p99), tok_per_sec.
- MetricsHub: per-run registry + aggregate summary (runs, tokens,
  ttft_p50/p95, e2e_p50/p95, mean tok/s).

### FR-5 Dashboard (`dashboard.py`)
- ThreadingHTTPServer: `/` SPA (vanilla JS WS client, color-coded event
  types, live stats line), `/api/runs`, `/api/metrics`, `/healthz`.
- Zero build step, zero deps — same feed a production client consumes.

### FR-6 CLI (`cli.py`)
- `run <task>`: headless event stream (human or --json).
- `bench -n N`: aggregate latency report.
- `run <task>` / `serve`: `--llm demo|auto|anthropic|openai|openrouter --model M`.
- `serve`: WS + dashboard with --token/--queue-size/--heartbeat.

## 4. Data model

**Event** (wire): `{"v":1,"id":int,"type":str,"ts":iso,"run":str,"data":{...}}`

**Client→server**: `{"type":"start","task":str}` ·
`{"type":"subscribe","run":id,"last_id":int}` ·
`{"type":"resume","run":id,"last_id":int}` · `{"type":"ping"}`

**Connection state**: queue (≤queue_size), run_id, last_seen_id,
dropped count, writer task.

**Run record** (registry): id, task, status(running|done|error),
started_at, ended_at, events.

## 5. Non-functional requirements

| ID | Requirement | Target |
|---|---|---|
| NFR-1 | Event ordering | monotonic ids per process; per-run causality preserved |
| NFR-2 | Memory bound | O(queue_size × conns + runs × replay_cap) — no unbounded growth |
| NFR-3 | Slow-client isolation | one blocked ws.send stalls only that connection's queue |
| NFR-4 | Latency visibility | ttft/e2e/tok-s per run; p50/p95 aggregate |
| NFR-5 | Availability | terminal run_end on all paths; heartbeat 20s; app ping/pong |
| NFR-6 | Security | auth before message loop; close code 4001; max frame 1MB |
| NFR-7 | Test runtime | 16 tests ≤ ~15s incl. real WS roundtrips |

## 6. Edge cases

| Case | Behavior |
|---|---|
| Queue full | offer→False, dropped++, lagged notice; resume recovers |
| close() on full queue | sentinel path can't deadlock (regression test) |
| Disconnect mid-run | run continues; replay buffer retains tail for resume |
| Resume unknown run | since() → [] + resumed{latest:0} |
| Malformed JSON frame | ignored (continue loop) |
| Tool args invalid JSON | json.loads raises → tool_result.error path? — args come from marker; invalid → error surfaced |
| reasoner raises mid-stream | error event + run_end(status=error) |
| Duplicate subscribe | set semantics — idempotent |

## 7. Production mapping

| stream-forge | Production analogue |
|---|---|
| event types | Vercel AI SDK stream / LangGraph stream_mode / OpenAI SSE parts |
| ReplayBuffer | Redis Streams (XREAD last_id) / Kafka offsets |
| Connection.queue | TCP backpressure + client buffer watermarks |
| _subs fanout | Redis pub/sub, Ably channels, API Gateway WS |
| auth token | JWT/API key at handshake (API Gateway authorizer) |
| MetricsHub | Prometheus histograms + Grafana; OTEL spans per run |
| reason_stream | Anthropic/OpenAI streaming adapter (~50 LOC) |
| dashboard | React + WS client; this SPA is the zero-dep reference |

## 8. API surface (Python)

```python
from streamforge.agent import StreamingAgent
from streamforge.server import StreamServer
from streamforge.protocol import Event, ReplayBuffer
agent = StreamingAgent(reason_stream=my_llm_stream, tools=my_tools)
# real providers: reason_stream_from_env() / anthropic_stream() / openai_compatible_stream()
srv = StreamServer(agent, auth_token="...", queue_size=1000)
port = await srv.start("127.0.0.1", 0)
```

## 9. Acceptance criteria

- [x] 16 tests pass incl. live WS roundtrips on ephemeral ports
- [x] Live serve: 532 ordered events to real client; metric event present
- [x] Auth rejection + resume replay verified
- [x] Dashboard + /api/runs live
- [x] Docs: BRD/PRD/TDD/DISCOVERY/SKILL/plugin consistent
