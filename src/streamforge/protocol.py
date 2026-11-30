"""Wire protocol: typed events with monotonic ids + replay buffer.

Every message is JSON: {"v":1,"id":N,"type":T,"ts":ISO,"run":RID,"data":{...}}

Types:
  run_start | status | token | tool_call_start | tool_call_delta |
  tool_call_end | tool_result | run_end | error | metric | heartbeat |
  lagged (server→slow consumer notice)
"""
from __future__ import annotations

import itertools
import json
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Iterator, Optional

_ids = itertools.count(1)


def _ts() -> str:
    return datetime.now(timezone.utc).isoformat()


@dataclass
class Event:
    type: str
    run: str
    data: dict = field(default_factory=dict)
    id: int = field(default_factory=lambda: next(_ids))
    ts: str = field(default_factory=_ts)
    v: int = 1

    def to_json(self) -> str:
        return json.dumps(
            {"v": self.v, "id": self.id, "type": self.type, "ts": self.ts,
             "run": self.run, "data": self.data}, separators=(",", ":"))

    @staticmethod
    def from_json(s: str) -> dict:
        return json.loads(s)


class ReplayBuffer:
    """Per-run ring buffer of recent events for resume (Last-Event-ID)."""

    def __init__(self, capacity: int = 500):
        self.capacity = capacity
        self._runs: dict[str, list[Event]] = {}

    def append(self, ev: Event) -> None:
        buf = self._runs.setdefault(ev.run, [])
        buf.append(ev)
        if len(buf) > self.capacity:
            del buf[: len(buf) - self.capacity]

    def since(self, run: str, last_id: int) -> list[Event]:
        return [e for e in self._runs.get(run, []) if e.id > last_id]

    def latest_id(self, run: str) -> int:
        buf = self._runs.get(run, [])
        return buf[-1].id if buf else 0


class RunRegistry:
    """Tracks active/finished runs for dashboard + fanout."""

    def __init__(self):
        self.runs: dict[str, dict] = {}

    def start(self, run_id: str, task: str) -> None:
        self.runs[run_id] = {"id": run_id, "task": task,
                             "status": "running",
                             "started_at": time.time(), "events": 0}

    def finish(self, run_id: str, status: str = "done") -> None:
        r = self.runs.get(run_id)
        if r:
            r["status"] = status
            r["ended_at"] = time.time()

    def event(self, run_id: str) -> None:
        r = self.runs.get(run_id)
        if r:
            r["events"] += 1

    def list(self) -> list[dict]:
        return [{k: v for k, v in r.items()} for r in
                sorted(self.runs.values(),
                       key=lambda r: r["started_at"], reverse=True)]
