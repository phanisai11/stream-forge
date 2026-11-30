"""stream-forge CLI — serve (WS+dashboard), run (headless stream),
bench (latency measurement)."""
from __future__ import annotations

import argparse
import asyncio
import json
import sys
import time

from .agent import StreamingAgent
from .metrics import MetricsHub
from .protocol import Event, ReplayBuffer
from .server import StreamServer


async def _collect(agent: StreamingAgent, task: str) -> list[Event]:
    return [ev async for ev in agent.run(task)]


def cmd_run(args) -> int:
    agent = StreamingAgent(token_delay=args.token_delay)
    events = asyncio.run(_collect(agent, args.task))
    for ev in events:
        if args.json:
            print(ev.to_json())
        else:
            d = ev.data
            if ev.type == "token":
                print(d["text"], end="", flush=True)
            elif ev.type == "tool_call_start":
                print(f"\n\n[tool] {d['name']}", flush=True)
            elif ev.type == "tool_result":
                print(f"[result] {json.dumps(d.get('result', d.get('error')))[:200]}")
            elif ev.type == "metric":
                print(f"\n\n[metric] ttft={d.get('ttft_ms')}ms "
                      f"e2e={d.get('e2e_ms')}ms tokens={d.get('tokens')}")
            elif ev.type in ("run_start", "run_end", "error"):
                print(f"\n[{ev.type}] {json.dumps(d)[:160]}")
    print()
    return 0


def cmd_bench(args) -> int:
    hub = MetricsHub()
    agent = StreamingAgent(token_delay=args.token_delay)
    t0 = time.time()
    for i in range(args.n):
        rid = f"bench-{i}"
        hub.start(rid)
        for ev in asyncio.run(_collect(agent, f"bench task {i}")):
            if ev.type == "token":
                hub.runs[rid].observe_token()
            elif ev.type == "tool_call_start":
                hub.runs[rid].tool_calls += 1
            elif ev.type in ("run_end", "error"):
                hub.runs[rid].finish()
    print(json.dumps(hub.summary_all(), indent=2))
    return 0


async def _serve(args) -> None:
    from .dashboard import DashboardServer
    agent = StreamingAgent(token_delay=args.token_delay)
    server = StreamServer(agent, auth_token=args.token or None,
                          queue_size=args.queue_size,
                          heartbeat_s=args.heartbeat)
    port = await server.start(args.host, args.ws_port)
    dash = DashboardServer(agent.registry, MetricsHub(),
                           host=args.host, port=args.http_port)
    http_port = dash.start()
    print(f"WS feed  → ws://{args.host}:{port}/ws")
    print(f"Dashboard→ http://{args.host}:{http_port}/")
    if args.token:
        print(f"auth     → token required ({args.token})")
    try:
        await asyncio.Event().wait()
    finally:
        await server.stop()
        dash.stop()


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(prog="streamforge")
    sub = ap.add_subparsers(dest="cmd", required=True)

    r = sub.add_parser("run", help="run agent headless, print event stream")
    r.add_argument("task")
    r.add_argument("--token-delay", type=float, default=0.005)
    r.add_argument("--json", action="store_true")

    b = sub.add_parser("bench", help="run N tasks, report latency stats")
    b.add_argument("-n", type=int, default=5)
    b.add_argument("--token-delay", type=float, default=0.0)

    s = sub.add_parser("serve", help="WS feed + live dashboard")
    s.add_argument("--host", default="127.0.0.1")
    s.add_argument("--ws-port", type=int, default=0)
    s.add_argument("--http-port", type=int, default=0)
    s.add_argument("--token", default="", help="optional auth token")
    s.add_argument("--queue-size", type=int, default=1000,
                   help="per-connection outbound bound (backpressure)")
    s.add_argument("--heartbeat", type=float, default=30.0)
    s.add_argument("--token-delay", type=float, default=0.01)

    args = ap.parse_args(argv)
    if args.cmd == "run":
        return cmd_run(args)
    if args.cmd == "bench":
        return cmd_bench(args)
    if args.cmd == "serve":
        try:
            asyncio.run(_serve(args))
        except KeyboardInterrupt:
            pass
        return 0
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
