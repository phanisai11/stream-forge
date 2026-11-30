# stream-safety

- Never send directly on a websocket inside the fanout loop — always
  conn.offer() through the bounded queue.
- Never grow queues unboundedly to "help" a slow client — lagged +
  resume is the contract.
- Never emit events without monotonic ids or after run_end.
- Never skip auth checks or move them after the message loop.
- Tool results must be JSON-serializable — use _jsonable() fallback.
