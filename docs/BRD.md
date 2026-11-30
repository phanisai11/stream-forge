# BRD — stream-forge

**Version**: 1.1 · **Status**: approved-for-build · **Owner**: realtime platform

---

## 1. Executive summary

Agent products are judged in real time: users watch tokens stream, tool
calls execute visibly, and operations dashboards update live. But naive
streaming fails in production — slow clients exhaust server memory,
dropped connections lose run context, fanout doesn't scale past one
process, and "is it fast enough?" has no measurable answer.

**stream-forge** is the real-time substrate for agent systems: a typed
WebSocket event protocol, bounded-queue backpressure, replay-based
resumability, multi-client fanout, optional auth, a live dashboard, and
per-run latency metrics — all verifiable with live-socket tests.

## 2. Business context

| Driver | Detail |
|---|---|
| Perceived latency = product quality | Streaming UX is table stakes for agent/copilot products (ChatGPT, Devin, Cursor) |
| Agents emit structured streams | Tokens AND tool calls AND status — a protocol problem, not just piping text |
| Production failure modes are specific | Slow consumers, reconnects, auth, multi-viewer fanout — each has a known pattern |
| FDE relevance | Google/Scale interviews probe low-latency design; this is the artifact that answers |

## 3. Problem statement

**Current state**: agent demos print text; nothing handles backpressure,
resume, auth, fanout, or latency measurement.

**Desired state**: a protocol + runtime where every production concern is
implemented and testable — and where swapping the demo reasoner for a
real LLM requires changing exactly one function.

## 4. Stakeholders

| Stakeholder | Interest |
|---|---|
| Agent developer | Emits events; plugs in LLM reasoner + tools |
| Frontend/dashboard consumer | Subscribes, resumes, renders |
| Platform/SRE | Queue bounds, heartbeats, auth, metrics |
| Interviewer | Verifies protocol + backpressure reasoning |

## 5. Business objectives

| ID | Objective | Measure |
|---|---|---|
| BO-1 | Typed streaming protocol | 11 event types, monotonic ids, terminal run_end guaranteed |
| BO-2 | Backpressure that degrades gracefully | bounded queues, lagged notices, no unbounded memory |
| BO-3 | Resumable feeds | last_id replay from per-run ring buffer |
| BO-4 | Multi-client fanout | N subscribers, one execution, isolated writer tasks |
| BO-5 | Latency evidence | TTFT/e2e/tokens per run; p50/p95 in bench |
| BO-6 | Product surface | zero-dep dashboard over the same feed |

## 6. Scope

### In scope
- WS server (hand-rolled RFC 6455, zero deps), auth, heartbeat, connection lifecycle
- Event protocol + ReplayBuffer + RunRegistry
- StreamingAgent runtime (reason_stream seam, tool-call streaming)
- Bounded-queue backpressure + lagged + resume
- MetricsHub (ttft/gaps/e2e/tok-s, aggregates)
- Embedded dashboard SPA + /api/runs + /api/metrics
- CLI run/bench/serve; live-socket tests; docs; plugin

### Out of scope
- Multi-instance fanout (Redis pub/sub) → documented mapping
- TLS termination, binary/protobuf framing
- Real LLM adapter (seam documented; demo reasoner deterministic)
- Persistence of streams (mapping to data-forge/agent-evals noted)

## 7. Success criteria

| Criterion | Evidence |
|---|---|
| Protocol correctness | live WS test: ordered run_start→run_end, all event types |
| Backpressure | saturated queue → lagged; close() can't deadlock |
| Resume | last_id-3 replay returns exactly the missed tail + notice |
| Auth | bad token closed before events; good token → pong |
| Observability | metric event per run; bench p50/p95 |
| Product | dashboard renders live feed; /api/runs lists runs |

## 8. Assumptions & constraints

- Single-process asyncio server; horizontal scale is a mapping, not a feature
- RFC 6455 implemented in-repo (wsproto.py): handshake, masking, fragmentation, ping/pong, close — value is in the protocol itself plus the layers above
- Token delay simulates LLM latency; real adapter plugs into reason_stream
- "ACU/NFR" here = latency percentiles, queue bounds, memory ceilings —
  not GPU economics (that's model-forge)

## 9. Risk register

| Risk | Likelihood | Impact | Mitigation |
|---|---|---|---|
| Slow consumer OOMs server | Medium | High | bounded queue + lagged + resume — tested |
| Event loss on disconnect | Medium | High | replay buffer + last_id — tested |
| One blocked socket stalls all | Low | High | per-conn writer task isolation |
| Protocol drift breaks clients | Medium | Medium | versioned events (v:1), monotonic ids, terminal guarantee |
| Demo reasoner perceived as fake | Medium | Low | documented seam; production adapter is one function |

## 10. Roadmap

- **v1.1** (done): core protocol + backpressure + resume + dashboard + docs
- **v1.2**: real LLM SSE adapter (Anthropic/OpenAI) behind reason_stream
- **v1.3**: Redis fanout for multi-instance; stream persistence
- **v2.0**: binary framing, consumer groups, SLA-tiered queues
