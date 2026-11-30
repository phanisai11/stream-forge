"""RFC 6455 WebSocket implementation — hand-rolled, zero dependencies.

Covers the full server-side contract an interviewer probes:
  - HTTP/1.1 Upgrade handshake (Sec-WebSocket-Accept =
    base64(SHA1(key + GUID))), version check, optional subprotocol
  - Frame codec: FIN/RSV/opcode, 7/16/64-bit payload lengths,
    client→server masking (enforced), server→client unmasked
  - Opcodes: continuation(0) text(1) binary(2) close(8) ping(9) pong(10)
  - Fragmentation reassembly for text/binary messages
  - Control-frame interleaving rules, ping→pong echo, close handshake
  - Payload size caps (DoS bound)

Client-side helpers (mask_frames=True path) exist so tests exercise the
same codec both directions.
"""
from __future__ import annotations

import asyncio
import base64
import hashlib
import os
import struct
from typing import Optional

GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

OP_CONT, OP_TEXT, OP_BINARY = 0x0, 0x1, 0x2
OP_CLOSE, OP_PING, OP_PONG = 0x8, 0x9, 0xA

MAX_PAYLOAD = 1 << 20          # 1 MiB per message
MAX_HEADER = 16 * 1024         # HTTP handshake cap


class WSProtocolError(Exception):
    pass


def accept_key(key: str) -> str:
    return base64.b64encode(
        hashlib.sha1((key + GUID).encode()).digest()).decode()


# ---------------------------------------------------------------- handshake --

async def read_http_request(reader: asyncio.StreamReader
                            ) -> tuple[str, dict[str, str]]:
    """Read request line + headers until CRLFCRLF. Returns (path, headers)."""
    data = b""
    while b"\r\n\r\n" not in data:
        chunk = await reader.read(4096)
        if not chunk:
            raise WSProtocolError("connection closed during handshake")
        data += chunk
        if len(data) > MAX_HEADER:
            raise WSProtocolError("handshake headers too large")
    head, _, rest = data.partition(b"\r\n\r\n")
    lines = head.decode("latin-1").split("\r\n")
    parts = lines[0].split(" ")
    if len(parts) < 2:
        raise WSProtocolError("bad request line")
    method, path = parts[0], parts[1]
    if method != "GET":
        raise WSProtocolError("websocket handshake requires GET")
    headers = {}
    for line in lines[1:]:
        if ":" in line:
            k, v = line.split(":", 1)
            headers[k.strip().lower()] = v.strip()
    # stash any bytes past the header boundary for the frame reader
    if rest:
        reader._buffer = rest + reader._buffer  # type: ignore[attr-defined]
    return path, headers


async def handshake(reader: asyncio.StreamReader,
                    writer: asyncio.StreamWriter,
                    path: str = "/"
                    ) -> tuple[str, dict, Optional[str]]:
    """Server-side upgrade. Returns (path, headers, subprotocol|None);
    raises WSProtocolError on bad request."""
    req_path, headers = await read_http_request(reader)
    if headers.get("upgrade", "").lower() != "websocket":
        raise WSProtocolError("missing Upgrade: websocket")
    if "upgrade" not in headers.get("connection", "").lower():
        raise WSProtocolError("missing Connection: Upgrade")
    key = headers.get("sec-websocket-key")
    if not key:
        raise WSProtocolError("missing Sec-WebSocket-Key")
    if headers.get("sec-websocket-version") != "13":
        raise WSProtocolError("unsupported Sec-WebSocket-Version")

    proto = headers.get("sec-websocket-protocol")
    accept = accept_key(key)
    resp = (
        "HTTP/1.1 101 Switching Protocols\r\n"
        "Upgrade: websocket\r\n"
        "Connection: Upgrade\r\n"
        f"Sec-WebSocket-Accept: {accept}\r\n"
        + (f"Sec-WebSocket-Protocol: {proto}\r\n" if proto else "")
        + "\r\n"
    )
    writer.write(resp.encode())
    await writer.drain()
    return req_path, headers, \
        (proto.split(",")[0].strip() if proto else None)


# ------------------------------------------------------------------- frames --

def _encode_length(n: int) -> bytes:
    if n < 126:
        return bytes([n])
    if n <= 0xFFFF:
        return struct.pack("!BH", 126, n)
    return struct.pack("!BQ", 127, n)


def encode_frame(opcode: int, payload: bytes = b"",
                 fin: bool = True, mask: bool = False) -> bytes:
    """Serialize one frame. mask=True required for client→server."""
    b0 = (0x80 if fin else 0) | (opcode & 0x0F)
    header = bytes([b0])
    n = len(payload)
    mask_bit = 0x80 if mask else 0
    if n < 126:
        header += bytes([mask_bit | n])
    elif n <= 0xFFFF:
        header += bytes([mask_bit | 126]) + struct.pack("!H", n)
    else:
        header += bytes([mask_bit | 127]) + struct.pack("!Q", n)
    if mask:
        key = os.urandom(4)
        header += key
        payload = bytes(b ^ key[i % 4] for i, b in enumerate(payload))
    return header + payload


async def read_exact(reader: asyncio.StreamReader, n: int) -> bytes:
    data = await reader.readexactly(n)
    return data


async def read_frame(reader: asyncio.StreamReader,
                     expect_masked: bool = True
                     ) -> tuple[bool, int, bytes]:
    """Read one frame → (fin, opcode, payload). Raises WSProtocolError."""
    h = await read_exact(reader, 2)
    b0, b1 = h[0], h[1]
    fin = bool(b0 & 0x80)
    rsv = b0 & 0x70
    opcode = b0 & 0x0F
    masked = bool(b1 & 0x80)
    length = b1 & 0x7F

    if rsv:
        raise WSProtocolError("RSV bits set — extensions unsupported")
    if opcode not in (OP_CONT, OP_TEXT, OP_BINARY, OP_CLOSE, OP_PING,
                      OP_PONG):
        raise WSProtocolError(f"unknown opcode {opcode}")
    if expect_masked and not masked:
        raise WSProtocolError("client frame not masked")
    if not expect_masked and masked:
        raise WSProtocolError("server frame must not be masked")

    if length == 126:
        length = struct.unpack("!H", await read_exact(reader, 2))[0]
    elif length == 127:
        length = struct.unpack("!Q", await read_exact(reader, 8))[0]
        if length > MAX_PAYLOAD:
            raise WSProtocolError("payload too large")
    if length > MAX_PAYLOAD:
        raise WSProtocolError("payload too large")

    mask_key = await read_exact(reader, 4) if masked else b""
    payload = await read_exact(reader, length) if length else b""
    if masked:
        payload = bytes(b ^ mask_key[i % 4]
                        for i, b in enumerate(payload))
    return fin, opcode, payload


# ------------------------------------------------------------ connection -----

class WSConnection:
    """One WebSocket endpoint. Server side: expect_masked=True.
    Client side (tests): pass client=True for masking + client handshake."""

    def __init__(self, reader: asyncio.StreamReader,
                 writer: asyncio.StreamWriter, client: bool = False):
        self.reader = reader
        self.writer = writer
        self.client = client
        self._frag_buf = bytearray()
        self._frag_opcode: Optional[int] = None
        self.closed = False

    # -- low-level send ------------------------------------------------------
    async def _send(self, opcode: int, payload: bytes = b"",
                    fin: bool = True) -> None:
        if self.closed:
            raise WSProtocolError("connection closed")
        self.writer.write(encode_frame(opcode, payload, fin=fin,
                                       mask=self.client))
        await self.writer.drain()

    async def send_text(self, text: str) -> None:
        await self._send(OP_TEXT, text.encode("utf-8"))

    async def send_bytes(self, data: bytes) -> None:
        await self._send(OP_BINARY, data)

    async def send_ping(self, payload: bytes = b"") -> None:
        await self._send(OP_PING, payload)

    async def send_pong(self, payload: bytes = b"") -> None:
        await self._send(OP_PONG, payload)

    async def send_close(self, code: int = 1000,
                         reason: str = "") -> None:
        body = struct.pack("!H", code) + reason.encode("utf-8")
        await self._send(OP_CLOSE, body)
        self.closed = True

    # -- receive -------------------------------------------------------------
    async def recv(self) -> tuple[str, object]:
        """Returns (kind, data): kind ∈ text|bytes|ping|pong|close.
        Reassembles fragmented messages transparently."""
        while True:
            try:
                fin, op, payload = await read_frame(
                    self.reader, expect_masked=not self.client)
            except (asyncio.IncompleteReadError, ConnectionError):
                self.closed = True
                return "close", (1006, "")

            if op == OP_PING:
                await self.send_pong(payload)
                return "ping", payload
            if op == OP_PONG:
                return "pong", payload
            if op == OP_CLOSE:
                code, reason = self._parse_close(payload)
                await self._send(OP_CLOSE, payload)  # echo
                self.closed = True
                return "close", (code, reason)

            if op in (OP_TEXT, OP_BINARY):
                if self._frag_opcode is not None:
                    raise WSProtocolError("new message before final fragment")
                if not fin:
                    self._frag_opcode, self._frag_buf = op, bytearray(payload)
                    continue
                return ("text" if op == OP_TEXT else "bytes"), payload

            if op == OP_CONT:
                if self._frag_opcode is None:
                    raise WSProtocolError("unexpected continuation frame")
                self._frag_buf += payload
                if len(self._frag_buf) > MAX_PAYLOAD:
                    raise WSProtocolError("fragmented message too large")
                if fin:
                    op0, buf = self._frag_opcode, bytes(self._frag_buf)
                    self._frag_opcode, self._frag_buf = None, bytearray()
                    return ("text" if op0 == OP_TEXT else "bytes"), buf
                continue

    @staticmethod
    def _parse_close(payload: bytes) -> tuple[int, str]:
        if len(payload) >= 2:
            code = struct.unpack("!H", payload[:2])[0]
            return code, payload[2:].decode("utf-8", "replace")
        return 1005, ""


async def client_connect(host: str, port: int, path: str = "/ws",
                         headers: Optional[dict] = None
                         ) -> tuple[WSConnection, asyncio.StreamWriter]:
    """Test/client-side connect: TCP + masked handshake."""
    reader, writer = await asyncio.open_connection(host, port)
    key = base64.b64encode(os.urandom(16)).decode()
    req = (
        f"GET {path} HTTP/1.1\r\nHost: {host}:{port}\r\n"
        "Upgrade: websocket\r\nConnection: Upgrade\r\n"
        f"Sec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n"
    )
    for k, v in (headers or {}).items():
        req += f"{k}: {v}\r\n"
    req += "\r\n"
    writer.write(req.encode())
    await writer.drain()
    # read response head
    resp = b""
    while b"\r\n\r\n" not in resp:
        chunk = await reader.read(4096)
        if not chunk:
            raise WSProtocolError("handshake failed: no response")
        resp += chunk
    head = resp.split(b"\r\n\r\n")[0].decode("latin-1")
    if "101" not in head.split("\r\n")[0]:
        raise WSProtocolError(f"handshake rejected: {head.splitlines()[0]}")
    return WSConnection(reader, writer, client=True), writer
