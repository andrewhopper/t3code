"""Live view of every message on the Overwatch bus, served as a web page.

    python -m t3_overwatch.bus_tap --sub tcp://127.0.0.1:7702 --host 100.x.y.z --port 7711
"""
from __future__ import annotations

import argparse
import asyncio
import collections
import json
import time
from typing import Any

PAGE = b"""<!doctype html><meta charset=utf-8>
<meta name=viewport content="width=device-width,initial-scale=1">
<style>body{margin:0;font:13px/1.4 ui-monospace,monospace;background:#111;color:#ddd}
#f{position:sticky;top:0;width:100%;box-sizing:border-box;padding:8px;font:inherit;background:#222;color:#fff;border:0}
pre{margin:0;padding:4px 8px;white-space:pre-wrap;word-break:break-all;border-bottom:1px solid #222}
b{color:#f90;font-weight:normal}</style>
<input id=f placeholder=topic><div id=l></div>
<script>
const l=document.getElementById('l'),f=document.getElementById('f');
function add(m){const p=document.createElement('pre');p.dataset.t=m.topic;
p.innerHTML='';const b=document.createElement('b');const d=new Date(m.ts);b.textContent=d.toLocaleTimeString([],{hour12:false})+'.'+String(d.getMilliseconds()).padStart(3,'0')+' '+m.topic;p.append(b,'\\n'+m.data);
p.hidden=f.value&&!m.topic.includes(f.value);l.prepend(p);while(l.childNodes.length>1000)l.lastChild.remove();}
f.oninput=()=>{for(const p of l.children)p.hidden=f.value&&!p.dataset.t.includes(f.value)};
new EventSource('events').onmessage=e=>add(JSON.parse(e.data));
</script>"""


class Tap:
    def __init__(self) -> None:
        self.recent: collections.deque[str] = collections.deque(maxlen=500)
        self.clients: set[asyncio.Queue[str]] = set()

    async def on_msg(self, msg: Any) -> None:
        line = json.dumps({
            "ts": int(time.time() * 1000),
            "topic": msg.topic,
            "data": json.dumps(msg.data, separators=(",", ":"))[:4000],
        })
        self.recent.append(line)
        for q in list(self.clients):
            if q.qsize() < 2000:
                q.put_nowait(line)

    async def handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            request = await reader.readline()
            while (await reader.readline()) not in (b"\r\n", b"\n", b""):
                pass
            path = request.split(b" ")[1] if request.count(b" ") >= 2 else b"/"
            if path.rstrip(b"/").endswith(b"events"):
                writer.write(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n"
                             b"Cache-Control: no-cache\r\nConnection: keep-alive\r\n\r\n")
                q: asyncio.Queue[str] = asyncio.Queue()
                for line in self.recent:
                    q.put_nowait(line)
                self.clients.add(q)
                try:
                    while True:
                        writer.write(f"data: {await q.get()}\n\n".encode())
                        await writer.drain()
                finally:
                    self.clients.discard(q)
            else:
                writer.write(b"HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nContent-Length: "
                             + str(len(PAGE)).encode() + b"\r\n\r\n" + PAGE)
                await writer.drain()
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        finally:
            writer.close()


async def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--sub", required=True)
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=7711)
    args = ap.parse_args()
    from overwatch_broker.subscriber import Subscriber

    tap = Tap()
    sub = Subscriber(args.sub)
    sub.subscribe("", tap.on_msg)
    server = await asyncio.start_server(tap.handle, args.host, args.port)
    await asyncio.gather(sub.run(), server.serve_forever())


if __name__ == "__main__":
    asyncio.run(main())
