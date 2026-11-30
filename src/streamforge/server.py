"""WebSocket server on raw asyncio + hand-rolled RFC 6455 (wsproto).

No websockets dependency — the frame codec, handshake, masking, ping/pong,
and close handshake are implemented in wsproto.py.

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
from urllib.parse import parse_qs, urlparse

from .agent import StreamingAgent
from .protocol import Event, ReplayBuffer, RunRegistry
from .wsproto import WSConnection, WSProtocolError, handshake


class Connection:
    """One WS client: bounded outbound queue = backpressure boundary."""

    def __init__(self, ws: WSConnection, queue_size: int = 1000):
        self.ws = ws
        self.queue: asyncio.Queue[Optional[str]] = asyncio.Queue(
            maxsize=queue_size)
        self.run_id: Optional[str] = None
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
                await self.ws.send_text(msg)
        except (WSProtocolError, ConnectionError):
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
        try:
            self.queue.get_nowait()
        except asyncio.QueueEmpty:
            pass
        try:
            self.queue.put_nowait(None)
        except asyncio.QueueFull:
            pass
        try:
            await self.ws.send_close(1001, "server shutdown")
        except Exception:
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
        self._server: Optional[asyncio.base_events.Server] = None

    # -- lifecycle ---------------------------------------------------------
    async def start(self, host: str = "127.0.0.1", port: int = 8765
                    ) -> int:
        self._server = await asyncio.start_server(
            self._handler, host, port)
        return self._server.sockets[0].getsockname()[1]

    async def stop(self) -> None:
        if self._server:
            self._server.close()
            await self._server.wait_closed()
        for c in list(self.connections):
            await c.close()

    # -- connection handler --------------------------------------------------
    async def _handler(self, reader: asyncio.StreamReader,
                       writer: asyncio.StreamWriter) -> None:
        conn: Optional[Connection] = None
        try:
            path, headers, _proto = await handshake(reader, writer)
            if self.auth_token:
                token = _query_param(path, "token") or \
                    headers.get("x-auth-token", "")
                if token != self.auth_token:
                    ws = WSConnection(reader, writer)
                    await ws.send_close(4001, "unauthorized")
                    return
            ws = WSConnection(reader, writer)
            conn = Connection(ws, self.queue_size)
            self.connections.add(conn)
            conn.start_writer()
            heartbeat = asyncio.create_task(self._heartbeat(conn))
            try:
                await self._message_loop(conn)
            finally:
                heartbeat.cancel()
        except WSProtocolError:
            pass
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        finally:
            if conn:
                self.connections.discard(conn)
                for subs in self._subs.values():
                    subs.discard(conn)
                await conn.close()
            try:
                writer.close()
            except Exception:
                pass

    async def _message_loop(self, conn: Connection) -> None:
        while True:
            kind, data = await conn.ws.recv()
            if kind == "close":
                return
            if kind != "text":
                continue
            try:
                msg = json.loads(data)
            except (json.JSONDecodeError, TypeError):
                continue
            mtype = msg.get("type")
            if mtype == "start":
                asyncio.create_task(self._run_task(conn, msg["task"]))
            elif mtype in ("subscribe", "resume"):
                self._subscribe(conn, msg["run"])
                for ev in self.replay.since(msg["run"],
                                             int(msg.get("last_id", 0))):
                    conn.offer(ev.to_json())
                if mtype == "resume":
                    conn.offer(json.dumps(
                        {"type": "resumed", "run": msg["run"],
                         "latest": self.replay.latest_id(msg["run"])}))
            elif mtype == "ping":
                conn.offer(json.dumps({"type": "pong",
                                       "ts": time.time()}))

    async def _heartbeat(self, conn: Connection) -> None:
        """WS-level ping frames keep intermediaries from idling out."""
        try:
            while True:
                await asyncio.sleep(self.heartbeat_s)
                await conn.ws.send_ping()
        except Exception:
            return

    # -- run execution + fanout ----------------------------------------------
    async def _run_task(self, origin: Connection, task: str) -> None:
        async for ev in self.agent.run(task):
            payload = ev.to_json()
            self._subscribe(origin, ev.run)
            for c in list(self._subs.get(ev.run, set())):
                if not c.offer(payload):
                    c.offer(json.dumps(
                        {"type": "lagged", "run": ev.run,
                         "dropped": c.dropped}))
            await asyncio.sleep(0)  # yield to writer tasks

    def _subscribe(self, conn: Connection, run_id: str) -> None:
        conn.run_id = run_id
        self._subs.setdefault(run_id, set()).add(conn)


def _query_param(path: str, name: str) -> str:
    return parse_qs(urlparse(path).query).get(name, [""])[0]
