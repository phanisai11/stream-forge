"""WebSocket server: auth, bounded send queues (backpressure), heartbeats,
run fanout to subscribers, resume via replay buffer.

Client protocol (JSON text frames):
  → {"type":"start","task":"..."}            start a run
  → {"type":"subscribe","run":"RID"}         attach to existing run
  → {"type":"resume","run":"RID","last_id":N} replay missed events
  → {"type":"ping"}                            app-level ping
Server pushes protocol.Events as JSON text frames; "lagged" notice when a
consumer falls behind the bounded queue.
"""
from __future__ import annotations

import asyncio
import json
import time
from typing import Optional

import websockets
from websockets.asyncio.server import ServerConnection, serve

from .agent import StreamingAgent
from .protocol import Event, ReplayBuffer, RunRegistry


class Connection:
    """One WS client: bounded outbound queue = backpressure boundary."""

    def __init__(self, ws: ServerConnection, queue_size: int = 1000):
        self.ws = ws
        self.queue: asyncio.Queue[Optional[str]] = asyncio.Queue(
            maxsize=queue_size)
        self.run_id: Optional[str] = None
        self.last_seen_id = 0
        self.dropped = 0
        self._writer: Optional[asyncio.Task] = None

    def start_writer(self) -> None:
        self._writer = asyncio.create_task(self._write_loop())

    async def _write_loop(self) -> None:
        try:
            while True:
                msg = await self.queue.get()
                if msg is None:
                    return
                await self.ws.send(msg)
        except Exception:
            return

    def offer(self, payload: str) -> bool:
        """Non-blocking enqueue; False = consumer too slow (lagged)."""
        try:
            self.queue.put_nowait(payload)
            return True
        except asyncio.QueueFull:
            self.dropped += 1
            return False

    async def close(self) -> None:
        if self._writer:
            self._writer.cancel()
            self._writer = None
        # make room for the sentinel even when the queue is saturated,
        # otherwise close() deadlocks on a lagged consumer
        try:
            self.queue.get_nowait()
        except asyncio.QueueEmpty:
            pass
        try:
            self.queue.put_nowait(None)
        except asyncio.QueueFull:
            pass


class StreamServer:
    def __init__(self, agent: Optional[StreamingAgent] = None,
                 auth_token: Optional[str] = None,
                 queue_size: int = 1000,
                 heartbeat_s: float = 30.0):
        self.agent = agent or StreamingAgent()
        self.registry = self.agent.registry
        self.replay = self.agent.replay
        self.auth_token = auth_token
        self.queue_size = queue_size
        self.heartbeat_s = heartbeat_s
        self.connections: set[Connection] = set()
        self._subs: dict[str, set[Connection]] = {}
        self._server = None

    # -- lifecycle ---------------------------------------------------------
    async def start(self, host: str = "127.0.0.1", port: int = 8765
                    ) -> int:
        self._server = await serve(self._handler, host, port,
                                   ping_interval=20,
                                   ping_timeout=20,
                                   max_size=1 << 20)
        return self._server.sockets[0].getsockname()[1]

    async def stop(self) -> None:
        if self._server:
            self._server.close()
            await self._server.wait_closed()
        for c in list(self.connections):
            await c.close()

    # -- connection handler --------------------------------------------------
    async def _handler(self, ws: ServerConnection) -> None:
        # auth: ?token=... required when auth_token set
        if self.auth_token:
            token = ws.request.headers.get("x-auth-token", "") or \
                _query_param(ws.request.path, "token")
            if token != self.auth_token:
                await ws.close(code=4001, reason="unauthorized")
                return
        conn = Connection(ws, self.queue_size)
        self.connections.add(conn)
        conn.start_writer()
        try:
            async for raw in ws:
                try:
                    msg = json.loads(raw)
                except json.JSONDecodeError:
                    continue
                mtype = msg.get("type")
                if mtype == "start":
                    asyncio.create_task(self._run_task(conn, msg["task"]))
                elif mtype == "subscribe":
                    self._subscribe(conn, msg["run"])
                    # replay recent events so the client catches up
                    last = int(msg.get("last_id", 0))
                    for ev in self.replay.since(msg["run"], last):
                        conn.offer(ev.to_json())
                elif mtype == "resume":
                    self._subscribe(conn, msg["run"])
                    for ev in self.replay.since(msg["run"],
                                                 int(msg.get("last_id", 0))):
                        conn.offer(ev.to_json())
                    conn.offer(json.dumps({"type": "resumed",
                                           "run": msg["run"],
                                           "latest": self.replay.latest_id(
                                               msg["run"])}))
                elif mtype == "ping":
                    conn.offer(json.dumps({"type": "pong",
                                           "ts": time.time()}))
        finally:
            self.connections.discard(conn)
            for subs in self._subs.values():
                subs.discard(conn)
            await conn.close()

    # -- run execution + fanout ----------------------------------------------
    async def _run_task(self, origin: Connection, task: str) -> None:
        rid_holder = {}

        async def broadcast():
            async for ev in self.agent.run(task):
                rid_holder["rid"] = ev.run
                payload = ev.to_json()
                self._subscribe(origin, ev.run)
                for c in list(self._subs.get(ev.run, set())):
                    if not c.offer(payload):
                        # slow consumer: tell it once, keep latest state via
                        # replay on next subscribe/resume
                        c.offer(json.dumps(
                            {"type": "lagged", "run": ev.run,
                             "dropped": c.dropped}))
                await asyncio.sleep(0)  # yield to writer tasks

        await broadcast()

    def _subscribe(self, conn: Connection, run_id: str) -> None:
        conn.run_id = run_id
        self._subs.setdefault(run_id, set()).add(conn)


def _query_param(path: str, name: str) -> str:
    if "?" not in path:
        return ""
    from urllib.parse import parse_qs, urlparse
    return parse_qs(urlparse(path).query).get(name, [""])[0]
