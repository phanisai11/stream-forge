"""Streaming agent: emits typed events — token deltas, tool calls with
streamed JSON args, results — with real timing for latency metrics.

The agent is a pluggable reasoner: `reason_stream(prompt, ctx)` yields
token strings; `tools` maps name → callable. Demo ships a deterministic
incident-copilot narrative so the full pipeline runs offline.
"""
from __future__ import annotations

import asyncio
import json
import time
import uuid
from typing import Any, AsyncIterator, Callable, Optional

from .protocol import Event, ReplayBuffer, RunRegistry

TokenStream = Callable[[str, dict], AsyncIterator[str]]
ToolFn = Callable[[dict], Any]


class StreamingAgent:
    def __init__(self, reason_stream: Optional[TokenStream] = None,
                 tools: Optional[dict[str, ToolFn]] = None,
                 registry: Optional[RunRegistry] = None,
                 replay: Optional[ReplayBuffer] = None,
                 token_delay: float = 0.015):
        self.reason_stream = reason_stream or _demo_reason_stream
        self.tools = tools or demo_tools()
        self.registry = registry or RunRegistry()
        self.replay = replay or ReplayBuffer()
        self.token_delay = token_delay

    async def run(self, task: str, run_id: Optional[str] = None
                  ) -> AsyncIterator[Event]:
        rid = run_id or uuid.uuid4().hex[:10]
        self.registry.start(rid, task)
        t0 = time.time()
        ttft: list[float] = []

        def emit(ev: Event) -> Event:
            self.replay.append(ev)
            self.registry.event(rid)
            return ev

        yield emit(Event("run_start", rid,
                         {"task": task, "agent": "streamforge-demo"}))
        yield emit(Event("status", rid, {"phase": "reasoning"}))

        prompt = f"TASK: {task}"
        first = True
        text_parts: list[str] = []
        try:
            async for tok in self.reason_stream(prompt, {"run": rid}):
                if self.token_delay:
                    await asyncio.sleep(self.token_delay)
                if first:
                    ttft.append(time.time() - t0)
                    first = False
                text_parts.append(tok)
                yield emit(Event("token", rid, {"text": tok}))

            # parse tool calls out of the narrative: [[TOOL:name {json}]]
            full = "".join(text_parts)
            for call in _extract_tool_calls(full):
                name, args_json = call
                yield emit(Event("tool_call_start", rid,
                                 {"name": name}))
                # stream the args JSON back in chunks (realistic)
                for i in range(0, len(args_json), 8):
                    chunk = args_json[i:i + 8]
                    yield emit(Event("tool_call_delta", rid,
                                     {"name": name, "chunk": chunk}))
                    await asyncio.sleep(self.token_delay)
                yield emit(Event("tool_call_end", rid,
                                 {"name": name, "args": args_json}))
                fn = self.tools.get(name)
                if fn is None:
                    yield emit(Event("tool_result", rid,
                                     {"name": name, "error": "unknown tool"}))
                    continue
                try:
                    result = fn(json.loads(args_json))
                    yield emit(Event("tool_result", rid,
                                     {"name": name,
                                      "result": _jsonable(result)}))
                except Exception as e:  # noqa: BLE001
                    yield emit(Event("tool_result", rid,
                                     {"name": name,
                                      "error": f"{type(e).__name__}: {e}"}))

            e2e = time.time() - t0
            yield emit(Event("metric", rid, {
                "ttft_ms": round(ttft[0] * 1000, 1) if ttft else None,
                "e2e_ms": round(e2e * 1000, 1),
                "tokens": len(text_parts),
            }))
            yield emit(Event("run_end", rid, {"status": "done",
                                              "answer_chars":
                                              len(full)}))
            self.registry.finish(rid, "done")
        except Exception as e:  # noqa: BLE001
            yield emit(Event("error", rid,
                             {"message": f"{type(e).__name__}: {e}"}))
            yield emit(Event("run_end", rid, {"status": "error"}))
            self.registry.finish(rid, "error")


def _extract_tool_calls(text: str) -> list[tuple[str, str]]:
    """Find [[TOOL:name {json}]] markers in the narrative."""
    out = []
    i = 0
    marker = "[[TOOL:"
    while True:
        j = text.find(marker, i)
        if j < 0:
            break
        k = text.find("]]", j)
        if k < 0:
            break
        body = text[j + len(marker):k].strip()
        name, _, argstr = body.partition(" ")
        out.append((name, argstr.strip() or "{}"))
        i = k + 2
    return out


def _jsonable(v: Any) -> Any:
    try:
        json.dumps(v)
        return v
    except (TypeError, ValueError):
        return str(v)


# -- demo reasoner + tools (deterministic, offline) ---------------------------

_DEMO_SCRIPT = {
    "default": (
        "I'll investigate the incident systematically. "
        "[[TOOL:fetch_logs {\"service\": \"payment-api\", \"window\": \"15m\"}]] "
        "[[TOOL:query_metrics {\"metric\": \"error_rate\", \"service\": \"payment-api\"}]] "
        "Based on the evidence: error rate spiked to 12% at 14:02 UTC "
        "correlating with deploy v2.14.3. Root cause: null pointer in the "
        "ledger client. Recommendation: roll back to v2.14.2 and add a "
        "canary gate. "
        "[[TOOL:draft_postmortem {\"title\": \"payment-api 502s\", "
        "\"severity\": \"SEV-1\"}]] "
        "Postmortem draft is ready for review."
    ),
}


async def _demo_reason_stream(prompt: str, ctx: dict) -> AsyncIterator[str]:
    script = _DEMO_SCRIPT["default"]
    for ch in script:
        yield ch


def demo_tools() -> dict[str, ToolFn]:
    return {
        "fetch_logs": lambda a: {
            "service": a.get("service"),
            "window": a.get("window"),
            "lines": [
                "14:02:11 ERROR ledger_client NullPointerException",
                "14:02:12 ERROR payment-api 502 upstream",
                "14:02:15 WARN  retry budget 80% consumed",
            ],
            "count": 3,
        },
        "query_metrics": lambda a: {
            "metric": a.get("metric"), "service": a.get("service"),
            "points": [{"t": "14:00", "v": 0.4},
                       {"t": "14:02", "v": 12.1},
                       {"t": "14:05", "v": 11.8}],
        },
        "draft_postmortem": lambda a: {
            "title": a.get("title"), "severity": a.get("severity"),
            "sections": ["summary", "timeline", "root_cause",
                         "action_items"],
            "draft_id": "pm-1042",
        },
    }
