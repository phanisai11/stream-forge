# TDD — stream-forge

## Strategy

Unit tests for protocol/agent/metrics + **live WS integration tests**
(real server, real client, ephemeral ports) + wsproto codec unit tests (RFC vector, masking enforcement, fragmentation, ping/pong/close, 16/64-bit lengths). 23 tests.

## Cases

| ID | Area | Case | Expected |
|---|---|---|---|
| TC-P1 | protocol | event JSON roundtrip | fields intact, id int |
| TC-P2 | protocol | ids monotonic | increasing |
| TC-P3 | protocol | replay since(last-3) | exactly 3 events |
| TC-P4 | protocol | registry lifecycle | done status, event count |
| TC-A1 | agent | full run sequence | run_start…metric…run_end, all tool types |
| TC-A2 | agent | tool exec | 3 results, no errors |
| TC-A3 | agent | unknown tool | error field, run completes |
| TC-A4 | agent | reasoner raises | error + run_end events |
| TC-A5 | agent | tool-call parsing | multiple markers extracted |
| TC-M1 | metrics | run summary | tokens/tool_calls/ttft/e2e |
| TC-M2 | metrics | hub aggregate | runs=2, tokens=2 |
| TC-M3 | metrics | percentile | p50 of [1..5]=3 |
| TC-W1 | ws | start→events | ordered run_start→run_end over real socket |
| TC-W2 | ws | auth | bad token closed; good token → pong |
| TC-W3 | ws | resume | replays last-3 + resumed notice |
| TC-W4 | ws | lagged/close | saturated queue doesn't deadlock shutdown |

## Verified live

```
serve → ws client: 532 events, ordered, metric ttft/e2e present
/api/runs → run record with status/events count
dashboard → HTML served, WS feed renders
```
