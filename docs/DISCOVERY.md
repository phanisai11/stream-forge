# DISCOVERY — stream-forge

## Decisions

- **hand-rolled RFC 6455 over websockets lib**: protocol correctness is implemented in-repo (wsproto.py) — handshake, masking enforcement, fragmentation, control frames; the lib was rejected to keep the dependency surface at zero
  (masking, fragmentation, ping/pong) is a solved problem; the
  *interesting* engineering is backpressure/resume/fanout, which is
  hand-built here. Documented in PRD mapping.
- **Bounded queue + lagged + resume** over "send everything": mirrors
  TCP backpressure honestly — slow consumers get notified and can
  catch up via last_id rather than silently growing server memory.
- **Per-connection writer task**: isolates a blocked ws.send to that
  client; the fanout loop never awaits a slow socket directly.
- **Tool calls as streamed events** (start/delta/end/result): matches
  how LLM APIs stream tool_calls — the protocol is production-shaped,
  not demo-shaped.
- **reason_stream seam**: demo reasoner is deterministic for offline
  tests; production swaps in an LLM SSE adapter yielding the same
  AsyncIterator[str] — no protocol changes needed.

## Invariants

- Event ids are monotonic per process; resume correctness depends on it.
- replay buffer is per-run ring — memory bounded by capacity × runs.
- queue_full ⇒ lagged notice, never blocking the fanout loop.
- auth check precedes the message loop — no events before auth.
- agent errors always terminate with run_end (status=error) — clients
  can rely on a terminal event.

## Extension points

- LLM adapter: implement TokenStream over Anthropic/OpenAI SSE.
- Multi-instance: replace in-process _subs with Redis pub/sub; replay
  buffer → Redis Streams.
- Persistence: append events to data-forge pipeline or agent-evals online.
- Binary/protobuf framing for high-throughput token streams.
