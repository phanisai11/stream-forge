"""Real LLM streaming adapters — SSE → token deltas.

stdlib-only (urllib + threading): each adapter runs a blocking SSE read in
a worker thread and pushes deltas onto an asyncio.Queue. Works with:

  - Anthropic Messages API  (stream=true, content_block_delta events)
  - Any OpenAI-compatible /chat/completions endpoint — OpenAI, Azure,
    LiteLLM proxy, Ollama, vLLM — including tool_calls streaming shape.

Both yield plain strings so they plug straight into
StreamingAgent(reason_stream=...). Auth via explicit args or env:
ANTHROPIC_API_KEY, OPENAI_API_KEY, OPENAI_BASE_URL.
"""
from __future__ import annotations

import asyncio
import json
import os
import queue
import threading
import urllib.request
from typing import AsyncIterator, Optional


class LLMStreamError(Exception):
    pass


def _sse_lines(body) -> "Iterator[str]":
    """Yield SSE 'data:' payloads; skip comments/blank/event lines."""
    for raw in body:
        line = raw.decode("utf-8", "replace").strip()
        if not line or line.startswith(":") or not line.startswith("data:"):
            continue
        yield line[5:].strip()


def _pump(resp, out: "queue.Queue", parse) -> None:
    """Thread: read SSE stream → parse → push str deltas; sentinel at end."""
    try:
        for payload in _sse_lines(resp):
            if payload == "[DONE]":
                break
            try:
                obj = json.loads(payload)
            except json.JSONDecodeError:
                continue
            delta = parse(obj)
            if delta:
                out.put(delta)
    except Exception as e:  # noqa: BLE001
        out.put(LLMStreamError(f"{type(e).__name__}: {e}"))
    finally:
        try:
            resp.close()
        except Exception:
            pass
        out.put(None)  # sentinel


async def _to_async(q: "queue.Queue") -> AsyncIterator[str]:
    loop = asyncio.get_running_loop()
    while True:
        item = await loop.run_in_executor(None, q.get)
        if item is None:
            return
        if isinstance(item, Exception):
            raise item
        yield item


def _post(url: str, headers: dict, body: dict) -> object:
    req = urllib.request.Request(
        url, data=json.dumps(body).encode(),
        headers={"Content-Type": "application/json", **headers},
        method="POST")
    return urllib.request.urlopen(req, timeout=120)


def anthropic_stream(api_key: Optional[str] = None,
                     model: str = "claude-sonnet-4-5",
                     system: str = "You are a concise SRE incident copilot.",
                     max_tokens: int = 1024,
                     base_url: str = "https://api.anthropic.com/v1"):
    """Return reason_stream(prompt, ctx) → AsyncIterator[str] for
    StreamingAgent. Streams text deltas from the Anthropic Messages API."""
    key = api_key or os.environ.get("ANTHROPIC_API_KEY")
    if not key:
        raise LLMStreamError("ANTHROPIC_API_KEY not set")

    def reason_stream(prompt: str, ctx: dict) -> AsyncIterator[str]:
        body = {
            "model": model, "max_tokens": max_tokens, "stream": True,
            "system": system,
            "messages": [{"role": "user", "content": prompt}],
        }
        resp = _post(f"{base_url}/messages",
                     {"x-api-key": key,
                      "anthropic-version": "2023-06-01",
                      "accept": "text/event-stream"}, body)

        def parse(obj):
            if obj.get("type") == "content_block_delta":
                d = obj.get("delta", {})
                if d.get("type") == "text_delta":
                    return d.get("text", "")
            return ""

        q: "queue.Queue" = queue.Queue()
        threading.Thread(target=_pump, args=(resp, q, parse),
                         daemon=True).start()
        return _to_async(q)

    return reason_stream


def openai_compatible_stream(api_key: Optional[str] = None,
                             model: str = "gpt-4o-mini",
                             base_url: str = "https://api.openai.com/v1",
                             system: str = "You are a concise SRE "
                                          "incident copilot."):
    """reason_stream for any OpenAI-compatible /chat/completions endpoint.

    base_url examples: OpenAI default, Azure via LiteLLM proxy,
    http://localhost:11434/v1 (Ollama), http://vllm-host:8000/v1.
    """
    key = api_key or os.environ.get("OPENAI_API_KEY", "")
    base = base_url.rstrip("/")

    def reason_stream(prompt: str, ctx: dict) -> AsyncIterator[str]:
        body = {
            "model": model, "stream": True,
            "messages": [
                {"role": "system", "content": system},
                {"role": "user", "content": prompt},
            ],
        }
        headers = {"Authorization": f"Bearer {key}"} if key else {}
        resp = _post(f"{base}/chat/completions", headers, body)

        def parse(obj):
            try:
                return obj["choices"][0]["delta"].get("content") or ""
            except (KeyError, IndexError, TypeError):
                return ""

        q: "queue.Queue" = queue.Queue()
        threading.Thread(target=_pump, args=(resp, q, parse),
                         daemon=True).start()
        return _to_async(q)

    return reason_stream


def openrouter_stream(api_key: Optional[str] = None,
                      model: str = "anthropic/claude-sonnet-4.5",
                      system: str = "You are a concise SRE "
                                   "incident copilot.",
                      base_url: str = "https://openrouter.ai/api/v1"):
    """reason_stream via OpenRouter — one key, hundreds of models.

    OpenRouter is OpenAI-compatible; this pins the provider quirks
    (HTTP-Referer/X-Title attribution headers) in one place.
    """
    key = api_key or os.environ.get("OPENROUTER_API_KEY")
    if not key:
        raise LLMStreamError("OPENROUTER_API_KEY not set")

    def reason_stream(prompt: str, ctx: dict) -> AsyncIterator[str]:
        body = {
            "model": model, "stream": True,
            "messages": [
                {"role": "system", "content": system},
                {"role": "user", "content": prompt},
            ],
        }
        resp = _post(f"{base_url}/chat/completions",
                     {"Authorization": f"Bearer {key}",
                      "HTTP-Referer": "https://github.com/phanisai11/"
                                      "stream-forge",
                      "X-Title": "stream-forge"}, body)

        def parse(obj):
            try:
                return obj["choices"][0]["delta"].get("content") or ""
            except (KeyError, IndexError, TypeError):
                return ""

        q: "queue.Queue" = queue.Queue()
        threading.Thread(target=_pump, args=(resp, q, parse),
                         daemon=True).start()
        return _to_async(q)

    return reason_stream


def reason_stream_from_env() -> Optional[object]:
    """Pick a real provider from env, else None (demo reasoner).

    Priority: Anthropic → OpenRouter → generic OpenAI-compatible.
    """
    if os.environ.get("ANTHROPIC_API_KEY"):
        return anthropic_stream()
    if os.environ.get("OPENROUTER_API_KEY"):
        return openrouter_stream()
    if os.environ.get("OPENAI_API_KEY") or os.environ.get("OPENAI_BASE_URL"):
        return openai_compatible_stream(
            base_url=os.environ.get("OPENAI_BASE_URL",
                                    "https://api.openai.com/v1"))
    return None
