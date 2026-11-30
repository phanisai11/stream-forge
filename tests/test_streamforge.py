import asyncio
import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from streamforge.protocol import Event, ReplayBuffer, RunRegistry
from streamforge.agent import StreamingAgent, _extract_tool_calls
from streamforge.metrics import MetricsHub, RunMetrics, _pct
from streamforge.server import StreamServer, Connection


# -- protocol ------------------------------------------------------------------
def test_event_json_roundtrip():
    ev = Event("token", "r1", {"text": "hi"})
    d = json.loads(ev.to_json())
    assert d["type"] == "token" and d["run"] == "r1" and d["v"] == 1
    assert isinstance(d["id"], int) and "ts" in d


def test_event_ids_monotonic():
    a, b = Event("x", "r"), Event("y", "r")
    assert b.id > a.id


def test_replay_buffer_since():
    rb = ReplayBuffer(capacity=10)
    for i in range(15):
        rb.append(Event("token", "r", {"i": i}))
    latest = rb.latest_id("r")
    evs = rb.since("r", latest - 3)
    assert len(evs) == 3
    assert evs[-1].id == latest
    assert rb.since("other", 0) == []


def test_registry_lifecycle():
    reg = RunRegistry()
    reg.start("r1", "task")
    reg.event("r1")
    reg.finish("r1", "done")
    runs = reg.list()
    assert runs[0]["status"] == "done" and runs[0]["events"] == 1


# -- agent ---------------------------------------------------------------------
def _collect(coro):
    return asyncio.run(_aiter(coro))


async def _aiter(agen):
    return [e async for e in agen]


def test_agent_emits_full_sequence():
    agent = StreamingAgent(token_delay=0)
    events = _collect(agent.run("investigate"))
    types = [e.type for e in events]
    assert types[0] == "run_start" and types[-1] == "run_end"
    assert types[-2] == "metric"
    assert "token" in types
    for t in ("tool_call_start", "tool_call_delta", "tool_call_end",
              "tool_result"):
        assert t in types
    # ids strictly increasing
    ids = [e.id for e in events]
    assert ids == sorted(ids)


def test_agent_tool_calls_parse_and_execute():
    agent = StreamingAgent(token_delay=0)
    events = _collect(agent.run("x"))
    results = [e for e in events if e.type == "tool_result"]
    assert len(results) == 3
    assert all("result" in r.data and "error" not in r.data
               for r in results)
    names = {r.data["name"] for r in results}
    assert names == {"fetch_logs", "query_metrics", "draft_postmortem"}


def test_agent_unknown_tool_errors_not_crashes():
    async def bad_stream(prompt, ctx):
        yield "[[TOOL:nope {}]]"
    agent = StreamingAgent(reason_stream=bad_stream, token_delay=0)
    events = _collect(agent.run("x"))
    res = [e for e in events if e.type == "tool_result"]
    assert res and res[0].data["error"] == "unknown tool"
    assert events[-1].type == "run_end"


def test_agent_error_path_emits_error_event():
    async def boom(prompt, ctx):
        yield "partial"
        raise RuntimeError("stream died")
    agent = StreamingAgent(reason_stream=boom, token_delay=0)
    events = _collect(agent.run("x"))
    types = [e.type for e in events]
    assert "error" in types and types[-1] == "run_end"
    assert any(e.type == "error" for e in events)


def test_extract_tool_calls_multiple():
    text = 'a [[TOOL:x {"a":1}]] b [[TOOL:y {}]] c'
    assert _extract_tool_calls(text) == [("x", '{"a":1}'), ("y", "{}")]
    assert _extract_tool_calls("no tools") == []


# -- metrics -------------------------------------------------------------------
def test_run_metrics_summary():
    m = RunMetrics("r")
    m.observe_token(); m.observe_token()
    m.tool_calls = 2
    m.finish()
    s = m.summary()
    assert s["tokens"] == 2 and s["tool_calls"] == 2
    assert s["ttft_ms"] is not None and s["e2e_ms"] is not None


def test_metrics_hub_aggregates():
    hub = MetricsHub()
    m1 = hub.start("a"); m1.observe_token(); m1.finish()
    m2 = hub.start("b"); m2.observe_token(); m2.finish()
    s = hub.summary_all()
    assert s["runs"] == 2 and s["tokens"] == 2


def test_pct():
    assert _pct([1, 2, 3, 4, 5], 50) == 3
    assert _pct([], 50) is None


# -- server (real WS roundtrip) -------------------------------------------------
async def test_ws_start_receives_events():
    from streamforge.wsproto import client_connect
    agent = StreamingAgent(token_delay=0)
    server = StreamServer(agent, queue_size=100)
    port = await server.start("127.0.0.1", 0)
    try:
        ws, writer = await client_connect("127.0.0.1", port, "/ws")
        try:
            await ws.send_text(json.dumps({"type": "start", "task": "t"}))
            seen = []
            while True:
                kind, data = await ws.recv()
                if kind == "close":
                    break
                ev = json.loads(data)
                seen.append(ev["type"])
                if ev["type"] == "run_end":
                    break
            assert seen[0] == "run_start" and seen[-1] == "run_end"
            assert "tool_result" in seen and "metric" in seen
        finally:
            writer.close()
    finally:
        await server.stop()


@pytest.mark.asyncio
async def test_ws_auth_rejects_bad_token():
    from streamforge.wsproto import WSProtocolError, client_connect
    server = StreamServer(auth_token="s3cret", queue_size=50)
    port = await server.start("127.0.0.1", 0)
    try:
        # bad token: WS handshake succeeds, server sends close(4001)
        ws, writer = await client_connect("127.0.0.1", port, "/ws")
        kind, data = await ws.recv()
        assert kind == "close"
        writer.close()
        # good token via query param
        ws2, w2 = await client_connect(
            "127.0.0.1", port, "/ws?token=s3cret")
        try:
            await ws2.send_text(json.dumps({"type": "ping"}))
            kind, data = await ws2.recv()
            assert json.loads(data)["type"] == "pong"
        finally:
            w2.close()
        # good token via header
        ws3, w3 = await client_connect(
            "127.0.0.1", port, "/ws",
            headers={"x-auth-token": "s3cret"})
        try:
            await ws3.send_text(json.dumps({"type": "ping"}))
            kind, data = await ws3.recv()
            assert json.loads(data)["type"] == "pong"
        finally:
            w3.close()
    finally:
        await server.stop()


@pytest.mark.asyncio
async def test_ws_resume_replays_events():
    from streamforge.wsproto import client_connect
    agent = StreamingAgent(token_delay=0)
    server = StreamServer(agent, queue_size=100)
    port = await server.start("127.0.0.1", 0)
    try:
        rid = None
        async for ev in agent.run("task"):
            rid = ev.run
        latest = agent.replay.latest_id(rid)
        ws, writer = await client_connect("127.0.0.1", port, "/ws")
        try:
            await ws.send_text(json.dumps(
                {"type": "resume", "run": rid,
                 "last_id": latest - 3}))
            replayed = []
            for _ in range(10):
                kind, data = await asyncio.wait_for(ws.recv(), 5)
                if kind == "close":
                    break
                replayed.append(json.loads(data))
                if replayed[-1].get("type") == "resumed":
                    break
            types = [m["type"] for m in replayed]
            assert "resumed" in types
            assert len(replayed) <= 5
        finally:
            writer.close()
    finally:
        await server.stop()


@pytest.mark.asyncio
async def test_ws_lagged_notice_on_full_queue():
    from streamforge.wsproto import client_connect
    server = StreamServer(StreamingAgent(token_delay=0.02),
                          queue_size=2)
    port = await server.start("127.0.0.1", 0)
    try:
        ws, writer = await client_connect("127.0.0.1", port, "/ws")
        try:
            await ws.send_text(json.dumps({"type": "start", "task": "t"}))
            # don't read — TCP buffers fill, server queue saturates
            await asyncio.sleep(0.8)
            assert len(server.connections) == 1
            # drain whatever arrived; server must still be alive
            try:
                while True:
                    kind, data = await asyncio.wait_for(ws.recv(), 0.5)
                    if kind == "close":
                        break
            except asyncio.TimeoutError:
                pass
        finally:
            writer.close()
    finally:
        await server.stop()


# -- wsproto: RFC 6455 codec ----------------------------------------------------
from streamforge.wsproto import (accept_key, encode_frame, read_frame,
                                 WSConnection, WSProtocolError)
import base64, hashlib, os, struct


def test_accept_key_rfc_vector():
    # RFC 6455 §1.3 example
    key = "dGhlIHNhbXBsZSBub25jZQ=="
    assert accept_key(key) == "s3pPLMBiTxaQ9kYGzzhZRbK+xOo="


def test_frame_encode_decode_roundtrip():
    async def go():
        reader = asyncio.StreamReader()
        payload = b"hello websocket"
        reader.feed_data(encode_frame(0x1, payload, mask=False))
        fin, op, data = await read_frame(reader, expect_masked=False)
        assert fin and op == 0x1 and data == payload
    asyncio.run(go())


def test_frame_lengths_16_and_64():
    for n in (125, 126, 70000):
        async def go():
            reader = asyncio.StreamReader()
            payload = b"x" * n
            reader.feed_data(encode_frame(0x2, payload))
            fin, op, data = await read_frame(reader, expect_masked=False)
            assert data == payload
        asyncio.run(go())


def test_masking_enforced_server_side():
    # client frame MUST be masked; unmasked → protocol error
    async def go():
        reader = asyncio.StreamReader()
        reader.feed_data(encode_frame(0x1, b"hi", mask=False))
        with pytest.raises(WSProtocolError):
            await read_frame(reader, expect_masked=True)
    asyncio.run(go())


def test_masked_frame_roundtrip():
    async def go():
        reader = asyncio.StreamReader()
        reader.feed_data(encode_frame(0x1, b"masked payload", mask=True))
        fin, op, data = await read_frame(reader, expect_masked=True)
        assert data == b"masked payload"
    asyncio.run(go())


def test_fragmented_message_reassembly():
    async def go():
        reader = asyncio.StreamReader()
        reader.feed_data(encode_frame(0x1, b"Hello, ", fin=False,
                                      mask=True))
        reader.feed_data(encode_frame(0x0, b"world", fin=True,
                                      mask=True))
        conn = WSConnection(reader, _NullWriter(), client=False)
        kind, data = await conn.recv()
        assert kind == "text" and data == b"Hello, world"
    asyncio.run(go())


class _NullWriter:
    def write(self, b): pass
    async def drain(self): pass
    def close(self): pass


def test_ping_pong_and_close_handshake():
    async def go():
        reader = asyncio.StreamReader()
        conn = WSConnection(reader, _NullWriter(), client=False)
        # server receives ping → auto pongs (pong goes to null writer)
        reader.feed_data(encode_frame(0x9, b"pingdata", mask=True))
        kind, data = await conn.recv()
        assert kind == "ping" and data == b"pingdata"
        # close frame → echo + closed
        reader.feed_data(encode_frame(0x8, struct.pack("!H", 1000),
                                      mask=True))
        kind, data = await conn.recv()
        assert kind == "close" and data[0] == 1000
        assert conn.closed
    asyncio.run(go())
