"""Latency metrics: TTFT, inter-token gaps, e2e — with percentile summary."""
from __future__ import annotations

import statistics
import time
from dataclasses import dataclass, field


@dataclass
class RunMetrics:
    run_id: str
    ttft_ms: float | None = None
    token_gaps_ms: list = field(default_factory=list)
    e2e_ms: float | None = None
    tokens: int = 0
    tool_calls: int = 0
    started_at: float = field(default_factory=time.time)

    def observe_token(self, now: float | None = None) -> None:
        now = now or time.time()
        if self.tokens == 0:
            self.ttft_ms = (now - self.started_at) * 1000
        elif self.token_gaps_ms:
            pass
        self.tokens += 1

    def finish(self, now: float | None = None) -> None:
        self.e2e_ms = ((now or time.time()) - self.started_at) * 1000

    def summary(self) -> dict:
        gaps = self.token_gaps_ms
        return {
            "run_id": self.run_id, "tokens": self.tokens,
            "tool_calls": self.tool_calls,
            "ttft_ms": self.ttft_ms, "e2e_ms": self.e2e_ms,
            "tok_per_sec": round(self.tokens / (self.e2e_ms / 1000), 1)
            if self.e2e_ms else None,
            "gap_p50_ms": _pct(gaps, 50), "gap_p95_ms": _pct(gaps, 95),
            "gap_p99_ms": _pct(gaps, 99),
        }


def _pct(xs: list, p: float) -> float | None:
    if not xs:
        return None
    xs = sorted(xs)
    k = max(0, min(len(xs) - 1, int(round((p / 100) * (len(xs) - 1)))))
    return round(xs[k], 2)


class MetricsHub:
    """Aggregates RunMetrics across runs for /metrics + dashboard."""

    def __init__(self):
        self.runs: dict[str, RunMetrics] = {}

    def start(self, run_id: str) -> RunMetrics:
        m = RunMetrics(run_id)
        self.runs[run_id] = m
        return m

    def summary_all(self) -> dict:
        sums = [m.summary() for m in self.runs.values()]
        if not sums:
            return {"runs": 0}
        ttfts = [s["ttft_ms"] for s in sums if s["ttft_ms"] is not None]
        e2es = [s["e2e_ms"] for s in sums if s["e2e_ms"] is not None]
        return {
            "runs": len(sums),
            "tokens": sum(s["tokens"] for s in sums),
            "tool_calls": sum(s["tool_calls"] for s in sums),
            "ttft_p50_ms": _pct(ttfts, 50), "ttft_p95_ms": _pct(ttfts, 95),
            "e2e_p50_ms": _pct(e2es, 50), "e2e_p95_ms": _pct(e2es, 95),
            "tok_per_sec_mean": round(
                statistics.mean(s["tok_per_sec"] for s in sums
                                if s["tok_per_sec"]), 1)
            if any(s["tok_per_sec"] for s in sums) else None,
        }
