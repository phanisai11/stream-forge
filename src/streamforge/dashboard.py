"""Live dashboard: stdlib HTTP server serving an embedded SPA that
subscribes to the WS feed and renders token/tool/metric events in real
time, plus GET /api/runs and /api/metrics."""
from __future__ import annotations

import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Optional

from .metrics import MetricsHub

PAGE = """<!doctype html><html><head><meta charset=utf-8><title>stream-forge</title>
<style>
body{font:14px/1.5 ui-monospace,Menlo,monospace;background:#0d1117;color:#c9d1d9;margin:0;padding:16px}
h1{font-size:16px;color:#58a6ff} #feed{max-width:900px}
.ev{padding:4px 8px;border-left:2px solid #30363d;margin:2px 0;white-space:pre-wrap;word-break:break-all}
.token{border-color:#238636}.tool{border-color:#d29922}.metric{border-color:#a371f7}.run_start,.run_end{border-color:#58a6ff;font-weight:600}
.error{border-color:#f85149;color:#f85149}.lagged{border-color:#d29922;color:#d29922}
.bar{display:flex;gap:8px;margin-bottom:12px}
input,button{background:#161b22;color:#c9d1d9;border:1px solid #30363d;padding:6px 10px;border-radius:6px;font:inherit}
button{cursor:pointer;background:#238636;border-color:#238636;color:#fff}
#stats{color:#8b949e;font-size:12px;margin-bottom:8px}
</style></head><body>
<h1>stream-forge live feed</h1>
<div class=bar>
<input id=task size=60 value="Investigate payment-api 502s"><button id=go>Run agent</button>
<input id=tok placeholder="auth token (if required)" size=14>
</div>
<div id=stats></div><div id=feed></div>
<script>
const feed=document.getElementById('feed'), stats=document.getElementById('stats');
const proto=location.protocol==='https:'?'wss':'ws';
const ws=new WebSocket(`${proto}://${location.host}/ws`);
ws.onopen=()=>ws.send(JSON.stringify({type:'ping'}));
ws.onmessage=(m)=>{const e=JSON.parse(m.data); render(e)};
function render(e){
  if(e.type==='pong')return;
  const d=document.createElement('div');
  d.className='ev '+(e.type==='token'?'token':e.type.startsWith('tool')?'tool':e.type);
  let txt=e.type;
  if(e.type==='token')txt+= ' '+e.data.text;
  else if(e.type==='metric')txt+=' '+JSON.stringify(e.data);
  else if(e.type==='tool_result')txt+=' '+e.data.name+' → '+JSON.stringify(e.data.result||e.data.error).slice(0,300);
  else if(e.type==='tool_call_delta')txt+=' '+e.data.name+' …';
  else txt+=' '+JSON.stringify(e.data).slice(0,300);
  d.textContent=`[${e.id}] ${txt}`;
  feed.appendChild(d); feed.scrollTop=feed.scrollHeight;
  if(e.type==='metric'){stats.textContent=`ttft ${e.data.ttft_ms}ms · e2e ${e.data.e2e_ms}ms · ${e.data.tokens} tok`}
}
document.getElementById('go').onclick=()=>{
  ws.send(JSON.stringify({type:'start',task:document.getElementById('task').value}));
};
fetch('/api/runs').then(r=>r.json()).then(rs=>{
  stats.textContent=rs.length+' runs on record';
});
</script></body></html>"""


class DashboardServer:
    def __init__(self, registry, metrics: Optional[MetricsHub] = None,
                 host: str = "127.0.0.1", port: int = 8080):
        self.registry = registry
        self.metrics = metrics or MetricsHub()
        self.host, self.port = host, port
        self._http: Optional[ThreadingHTTPServer] = None
        outer = self

        class H(BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def _json(self, code, obj):
                body = json.dumps(obj, default=str).encode()
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def do_GET(self):
                if self.path == "/" or self.path.startswith("/index"):
                    body = PAGE.encode()
                    self.send_response(200)
                    self.send_header("Content-Type", "text/html")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                elif self.path == "/api/runs":
                    self._json(200, outer.registry.list())
                elif self.path == "/api/metrics":
                    self._json(200, outer.metrics.summary_all())
                elif self.path == "/healthz":
                    self._json(200, {"ok": True})
                else:
                    self._json(404, {"error": "not found"})

        self._handler = H

    def start(self) -> int:
        self._http = ThreadingHTTPServer((self.host, self.port), self._handler)
        self.port = self._http.server_address[1]
        threading.Thread(target=self._http.serve_forever, daemon=True).start()
        return self.port

    def stop(self) -> None:
        if self._http:
            self._http.shutdown()
