# ws-protocol

Extend the stream-forge event protocol.

- New event type → add to protocol docstring + agent emit points +
  dashboard render() + a test asserting the sequence.
- New client message → handle in server._handler before the loop ends;
  keep messages small JSON.
- Never break monotonic ids or the run_end terminal guarantee.
- Backpressure rule: server→client sends go through conn.offer() only —
  never await ws.send in the fanout path.
