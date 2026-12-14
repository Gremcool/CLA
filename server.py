"""
Testimony Wall front server
===========================
One program that sits in front of the Streamlit app:

  phones   ->  /?view=submit  (or /share)   a light web page + a tiny API (this file, fast, thousands at once)
  screen   ->  /?view=screen                passed through to Streamlit
  admin    ->  /?view=operator              passed through to Streamlit

Streamlit keeps one live session per open page, which is perfect for the screen and the admin page but
cannot serve thousands of phones. So phones never touch Streamlit: they load one small page and send plain
requests. Submissions are written to the database in batches, and reactions are counted in memory and
saved as one row per kind every half second. The screen reads the same database file.

Start it:  python server.py          (starts Streamlit for you on an internal port)
Settings:  PORT                public port (Railway sets this)           default 8080
           STREAMLIT_PORT      internal Streamlit port                    default 8502
           TESTIMONY_DB        database file                              default testimonies.db
           LOADTEST_KEY        optional; lets loadtest.py flag its messages as simulated
"""
import asyncio
import atexit
import json
import os
import random
import signal
import sqlite3
import subprocess
import sys
import threading
import time
from contextlib import asynccontextmanager

import httpx
import uvicorn
from starlette.applications import Starlette
from starlette.background import BackgroundTask
from starlette.requests import Request
from starlette.responses import HTMLResponse, JSONResponse, PlainTextResponse, Response, StreamingResponse
from starlette.routing import Route, WebSocketRoute
from starlette.websockets import WebSocket

import core

DB_PATH = os.environ.get("TESTIMONY_DB", "testimonies.db")
ST_PORT = int(os.environ.get("STREAMLIT_PORT", "8502"))
LOADTEST_KEY = os.environ.get("LOADTEST_KEY", "")
UPSTREAM = f"http://127.0.0.1:{ST_PORT}"
HERE = os.path.dirname(os.path.abspath(__file__))

QUEUE_LIMIT = 20000          # refuse new submissions beyond this many waiting to be saved (protects memory)
BATCH_MAX = 500              # most submissions saved in one database transaction
REACT_PER_REQUEST = 8        # most taps one phone can add per request
REACT_MIN_GAP = 0.7          # seconds between two reaction requests from one phone

state = {"config": b"{}", "settings": {}, "valid_cats": []}
submit_q: "asyncio.Queue" = None            # (name, text, cat, test, future)
inflight = {}                               # request id -> future, so a retried request is never saved twice
last_submit = {}                            # device id -> time of last accepted submission
last_react = {}                             # device id -> time of last accepted reaction request
buckets = {k: 0 for k in core.REACTIONS}    # reactions waiting to be saved


# --------------------------------------------------------------------------- #
# Database work (runs in worker threads, never blocks the event loop)
# --------------------------------------------------------------------------- #
def db():
    c = sqlite3.connect(DB_PATH, timeout=30, isolation_level=None)
    c.row_factory = sqlite3.Row
    c.execute("PRAGMA busy_timeout=30000")
    return c


def load_config():
    c = db()
    try:
        s = core.read_settings(c)
        cats = [{"k": r["key"], "n": r["label"], "c": r["color"]}
                for r in c.execute("SELECT key,label,color FROM categories WHERE active=1 ORDER BY sort, rowid")]
    finally:
        c.close()
    cfg = {"header": s["header"] or "Testimony Wall", "cats": cats, "reactions": s["reactions"],
           "maxWords": core.MAX_WORDS, "cooldown": core.SEND_COOLDOWN}
    return cfg, s, [c_["k"] for c_ in cats]


def write_batch(batch):
    """Saves a batch of submissions in ONE transaction. Returns one result per submission."""
    c = db()
    try:
        c.execute("BEGIN IMMEDIATE")
        s = core.read_settings(c)
        valid = [r[0] for r in c.execute("SELECT key FROM categories WHERE active=1 ORDER BY sort, rowid")]
        n, w, p = c.execute(core.QUEUE_SUMS).fetchone()
        now, out = time.time(), []
        for name, text, cat, test in batch:
            if cat not in valid:
                cat = valid[0] if valid else "healing"
            wc = core.words(text)
            status = "queued" if (s["auto"] and not core.is_flagged(text)) else "pending"
            cur = c.execute(
                "INSERT INTO t(name,text,cat,status,sort_key,words,pages,created,test) VALUES(?,?,?,?,0,?,?,?,?)",
                (name, text, cat, status, wc, json.dumps(core.paginate(text)), now, 1 if test else 0))
            c.execute("UPDATE t SET sort_key=id WHERE id=?", (cur.lastrowid,))
            if status == "queued":
                out.append({"ok": True, "status": "queued", "pos": n + 1, "eta": round(core.eta_secs(n, w, p, s["pace"], s["gap"]))})
                n, w, p = n + 1, w + wc, p + (wc + core.PAGE_WORDS - 1) // core.PAGE_WORDS
            else:
                out.append({"ok": True, "status": "pending", "pos": 0, "eta": 0})
        c.execute("COMMIT")
        return out
    except Exception:
        if c.in_transaction:
            c.execute("ROLLBACK")
        raise
    finally:
        c.close()


def write_reactions(rows):
    c = db()
    try:
        c.execute("BEGIN IMMEDIATE")
        now = time.time()
        for kind, n in rows:
            c.execute("INSERT INTO reactions(kind,ts,n) VALUES(?,?,?)", (kind, now, n))
        c.execute("COMMIT")
    except Exception:
        if c.in_transaction:
            c.execute("ROLLBACK")
        raise
    finally:
        c.close()


# --------------------------------------------------------------------------- #
# Background jobs
# --------------------------------------------------------------------------- #
async def config_loop():
    while True:
        try:
            cfg, s, valid = await asyncio.to_thread(load_config)
            state["config"] = json.dumps(cfg).encode()
            state["settings"], state["valid_cats"] = s, valid
        except Exception as ex:
            print("config refresh failed:", ex, flush=True)
        await asyncio.sleep(2)


async def writer_loop():
    while True:
        first = await submit_q.get()
        await asyncio.sleep(0.05)                       # let simultaneous submissions gather into one batch
        batch = [first]
        while len(batch) < BATCH_MAX and not submit_q.empty():
            batch.append(submit_q.get_nowait())
        try:
            results = await asyncio.to_thread(write_batch, [(b[0], b[1], b[2], b[3]) for b in batch])
            for b, r in zip(batch, results):
                if not b[4].done():
                    b[4].set_result(r)
        except Exception as ex:
            print("save failed:", ex, flush=True)
            for b in batch:
                if not b[4].done():
                    b[4].set_result({"ok": False, "error": "busy", "retry": True})


async def reactions_loop():
    while True:
        await asyncio.sleep(0.5)
        rows = [(k, min(n, 500)) for k, n in buckets.items() if n > 0]
        for k in buckets:
            buckets[k] = 0
        if rows:
            try:
                await asyncio.to_thread(write_reactions, rows)
            except Exception as ex:
                print("reaction save failed:", ex, flush=True)


async def tidy_loop():
    while True:
        await asyncio.sleep(60)
        cutoff = time.time() - 600
        for d in (last_submit, last_react):
            for k in [k for k, t in d.items() if t < cutoff]:
                d.pop(k, None)


@asynccontextmanager
async def lifespan(app):
    global submit_q
    core.ensure_db(DB_PATH)
    submit_q = asyncio.Queue()
    cfg, s, valid = await asyncio.to_thread(load_config)
    state["config"], state["settings"], state["valid_cats"] = json.dumps(cfg).encode(), s, valid
    tasks = [asyncio.create_task(f()) for f in (config_loop, writer_loop, reactions_loop, tidy_loop)]
    try:
        yield
    finally:
        for t in tasks:
            t.cancel()


# --------------------------------------------------------------------------- #
# Phone API
# --------------------------------------------------------------------------- #
def device_id(data, request):
    did = str(data.get("did") or "")[:48]
    return did or (request.headers.get("x-forwarded-for", "").split(",")[0].strip() or "anon")


async def api_config(request: Request):
    return Response(state["config"], media_type="application/json", headers={"Cache-Control": "no-store"})


async def api_submit(request: Request):
    raw = await request.body()
    if len(raw) > 40000:
        return JSONResponse({"ok": False, "error": "That is too long to send."}, status_code=413)
    try:
        data = json.loads(raw)
    except ValueError:
        return JSONResponse({"ok": False, "error": "Something went wrong. Please try again."}, status_code=400)
    rid = str(data.get("rid") or "")[:48]
    if rid and rid in inflight:                                   # a retry of a request we already have
        return JSONResponse(await asyncio.shield(inflight[rid]))
    if data.get("hp"):                                            # hidden field filled in: a bot
        return JSONResponse({"ok": True, "status": "queued", "pos": 0, "eta": 0})
    text = str(data.get("text") or "").strip()
    name = (str(data.get("name") or "").strip()[:30]) or "Anonymous"
    wc = core.words(text)
    if wc < 5:
        return JSONResponse({"ok": False, "error": "Please write a little more."}, status_code=400)
    if wc > core.MAX_WORDS:
        return JSONResponse({"ok": False, "error": f"Please keep it to {core.MAX_WORDS} words or fewer."}, status_code=400)
    did, now = device_id(data, request), time.time()
    wait = core.SEND_COOLDOWN - (now - last_submit.get(did, 0))
    if wait > 0:
        return JSONResponse({"ok": False, "error": f"Please wait {int(wait) + 1} seconds before sending another."}, status_code=429)
    if submit_q.qsize() > QUEUE_LIMIT:
        return JSONResponse({"ok": False, "error": "busy", "retry": True}, status_code=503)
    last_submit[did] = now
    test = bool(LOADTEST_KEY) and request.headers.get("x-loadtest") == LOADTEST_KEY
    fut = asyncio.get_running_loop().create_future()
    if rid:
        inflight[rid] = fut
        fut.add_done_callback(lambda f, r=rid: asyncio.get_running_loop().call_later(600, inflight.pop, r, None))
    await submit_q.put((name, text, str(data.get("cat") or ""), test, fut))
    result = await asyncio.shield(fut)
    if not result.get("ok"):
        last_submit.pop(did, None)                                # not saved: let them try again straight away
        inflight.pop(rid, None)
        return JSONResponse(result, status_code=503)
    return JSONResponse(result)


async def api_react(request: Request):
    raw = await request.body()
    if len(raw) > 2000:
        return JSONResponse({"ok": False}, status_code=413)
    try:
        data = json.loads(raw)
    except ValueError:
        return JSONResponse({"ok": False}, status_code=400)
    if not state["settings"].get("reactions", True):
        return JSONResponse({"ok": False, "on": False})
    did, now = device_id(data, request), time.time()
    if now - last_react.get(did, 0) < REACT_MIN_GAP:
        return JSONResponse({"ok": True, "on": True, "skipped": True})
    last_react[did] = now
    left = REACT_PER_REQUEST
    for kind, n in (data.get("counts") or {}).items():
        if kind in buckets and left > 0:
            try:
                n = max(0, min(int(n), left))
            except (TypeError, ValueError):
                continue
            buckets[kind] += n
            left -= n
    return JSONResponse({"ok": True, "on": True})


async def phone_page(request: Request):
    return HTMLResponse(PHONE_HTML, headers={"Cache-Control": "no-cache"})


async def healthz(request: Request):
    return PlainTextResponse("ok")


# --------------------------------------------------------------------------- #
# Everything else goes to Streamlit (screen page, admin page, Streamlit's own files and websocket)
# --------------------------------------------------------------------------- #
HOP = {"connection", "keep-alive", "proxy-authenticate", "proxy-authorization", "te", "trailers",
       "transfer-encoding", "upgrade", "host", "content-length"}
client = httpx.AsyncClient(timeout=httpx.Timeout(60.0, connect=5.0), limits=httpx.Limits(max_connections=300))
STARTING = """<!doctype html><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<meta http-equiv="refresh" content="3"><title>Starting…</title>
<body style="font-family:system-ui,sans-serif;background:#181A2B;color:#FFFDF8;display:grid;place-items:center;height:100vh;margin:0">
<p>The testimony screen is starting. This page will reload by itself…</p></body>"""


async def root(request: Request):
    if request.query_params.get("view") == "submit":
        return await phone_page(request)
    return await proxy_http(request)


async def proxy_http(request: Request):
    url = UPSTREAM + request.url.path + (("?" + request.url.query) if request.url.query else "")
    headers = {k: v for k, v in request.headers.items() if k.lower() not in HOP}
    try:
        body = await request.body()
        req = client.build_request(request.method, url, headers=headers, content=body)
        r = await client.send(req, stream=True)
    except (httpx.ConnectError, httpx.ConnectTimeout):
        return HTMLResponse(STARTING, status_code=503)
    out = {k: v for k, v in r.headers.items() if k.lower() not in {"connection", "keep-alive", "transfer-encoding"}}
    return StreamingResponse(r.aiter_raw(), status_code=r.status_code, headers=out, background=BackgroundTask(r.aclose))


async def proxy_ws(ws: WebSocket):
    from websockets.asyncio.client import connect
    sub = ws.scope.get("subprotocols") or []
    extra = {k: v for k, v in ws.headers.items() if k.lower() in ("cookie", "user-agent")}
    try:
        up = await connect(f"ws://127.0.0.1:{ST_PORT}{ws.url.path}" + (("?" + ws.url.query) if ws.url.query else ""),
                           subprotocols=sub or None, additional_headers=extra, origin=UPSTREAM,
                           max_size=None, compression=None, open_timeout=10)
    except Exception:
        await ws.close(code=1013)
        return
    await ws.accept(subprotocol=up.subprotocol)

    async def to_browser():
        async for msg in up:
            if isinstance(msg, bytes):
                await ws.send_bytes(msg)
            else:
                await ws.send_text(msg)

    async def to_streamlit():
        while True:
            m = await ws.receive()
            if m["type"] == "websocket.disconnect":
                return
            if m.get("bytes") is not None:
                await up.send(m["bytes"])
            elif m.get("text") is not None:
                await up.send(m["text"])

    tasks = [asyncio.create_task(to_browser()), asyncio.create_task(to_streamlit())]
    try:
        await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
    finally:
        for t in tasks:
            t.cancel()
        try:
            await up.close()
        except Exception:
            pass
        try:
            await ws.close()
        except Exception:
            pass


ALL = ["GET", "POST", "PUT", "DELETE", "PATCH", "OPTIONS", "HEAD"]
app = Starlette(
    lifespan=lifespan,
    routes=[
        Route("/", root, methods=ALL),
        Route("/share", phone_page),
        Route("/healthz", healthz),
        Route("/api/config", api_config),
        Route("/api/submit", api_submit, methods=["POST"]),
        Route("/api/react", api_react, methods=["POST"]),
        WebSocketRoute("/{path:path}", proxy_ws),
        Route("/{path:path}", proxy_http, methods=ALL),
    ],
)


# --------------------------------------------------------------------------- #
# The phone page: one small file, no framework, same look as the rest of the app
# --------------------------------------------------------------------------- #
PHONE_HTML = r'''<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<title>Share a testimony</title>
<meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover">
<meta name="theme-color" content="#F5EFE3">
<link rel="preconnect" href="https://fonts.googleapis.com"><link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
<link href="https://fonts.googleapis.com/css2?family=Fredoka:wght@400;500;600;700&family=Nunito+Sans:wght@400;600;700;800&display=swap" rel="stylesheet">
<style>
:root{--bg:#F5EFE3;--card:#FFFDF8;--ink:#181A2B;--muted:#555468;--line:#181A2B;--soft2:rgba(24,26,43,.14);--field:#FFFDF8;
 --yellow:#FFC93C;--orange:#FF7A1A;--mint:#7ADFB0;--peri:#9DB4FF;
 --head:'Fredoka','Trebuchet MS',system-ui,sans-serif;--body:'Nunito Sans','Segoe UI',system-ui,-apple-system,sans-serif;color-scheme:light}
@media (prefers-color-scheme:dark){:root:not([data-theme="light"]){--bg:#181A2B;--card:#262A45;--ink:#FFFDF8;--muted:#B7B3C9;--line:rgba(255,253,248,.4);--soft2:rgba(255,253,248,.18);--field:#1D2038;color-scheme:dark}}
:root[data-theme="dark"]{--bg:#181A2B;--card:#262A45;--ink:#FFFDF8;--muted:#B7B3C9;--line:rgba(255,253,248,.4);--soft2:rgba(255,253,248,.18);--field:#1D2038;color-scheme:dark}
*{box-sizing:border-box}
html,body{margin:0;background:var(--bg);color:var(--ink);font-family:var(--body);-webkit-font-smoothing:antialiased}
body{padding:max(14px,env(safe-area-inset-top)) 16px calc(120px + env(safe-area-inset-bottom))}
button,input,textarea{font:inherit;color:inherit}
:focus-visible{outline:3px solid var(--yellow);outline-offset:2px}
.appsw{position:fixed;top:max(10px,env(safe-area-inset-top));right:12px;z-index:20;display:flex;gap:2px;padding:2px;border-radius:99px;background:var(--card);border:2px solid var(--line)}
.appsw button{border:0;border-radius:99px;padding:5px 12px;background:transparent;font-weight:800;font-size:13px;cursor:pointer}
.appsw button[aria-pressed="true"]{background:var(--yellow);color:#181A2B}
.wrap{max-width:560px;margin:0 auto;padding-top:46px}
.eyebrow{font-family:var(--head);font-weight:600;font-size:13px;letter-spacing:.14em;text-transform:uppercase;color:var(--orange);margin:0 0 4px}
h1{font-family:var(--head);font-weight:600;font-size:40px;line-height:1.04;margin:0 0 8px}
.sub{margin:0 0 16px;color:var(--muted);font-weight:600;font-size:17px;line-height:1.4}
.tabs{display:flex;gap:8px;margin:12px 0 18px;border-bottom:2px solid var(--soft2)}
.tabs button{border:0;background:transparent;padding:10px 6px;margin-right:10px;font-family:var(--head);font-weight:600;font-size:18px;color:var(--muted);border-bottom:4px solid transparent;margin-bottom:-2px;cursor:pointer}
.tabs button[aria-selected="true"]{color:var(--ink);border-bottom-color:var(--yellow)}
.card{background:var(--card);border:2px solid var(--line);border-radius:20px;padding:16px}
.lbl{display:block;font-weight:800;font-size:14px;margin:14px 0 6px}
.lbl:first-child{margin-top:0}
.pills{display:flex;flex-wrap:wrap;gap:8px}
.pill{border:2px solid var(--line);background:var(--card);border-radius:99px;padding:8px 14px;font-weight:800;font-size:15px;cursor:pointer}
.pill[aria-pressed="true"]{background:var(--yellow);color:#181A2B;border-color:#181A2B}
input[type=text],textarea{width:100%;border:2px solid var(--line);border-radius:14px;background:var(--field);padding:12px 14px;font-size:17px;font-weight:600}
textarea{min-height:200px;resize:vertical;line-height:1.45}
::placeholder{color:var(--muted);opacity:.8}
.count{display:flex;justify-content:space-between;color:var(--muted);font-size:14px;font-weight:700;margin-top:6px}
.count .bad{color:#d6334d}
.hp{position:absolute;left:-9999px;width:1px;height:1px;opacity:0}
.send{width:100%;margin-top:14px;border:2px solid #181A2B;border-radius:16px;background:var(--yellow);color:#181A2B;font-family:var(--head);font-weight:600;font-size:20px;padding:14px;cursor:pointer}
.send:disabled{opacity:.45;cursor:not-allowed}
.send{scroll-margin-bottom:130px}
textarea,input[type=text]{scroll-margin-bottom:130px}
.msg{min-height:22px;margin-top:10px;font-weight:700;font-size:15px;color:#d6334d}
.done{text-align:center;padding:26px 8px}
.done h1{font-size:36px}
.pos{display:inline-block;background:var(--card);border:2px solid var(--line);border-radius:20px;padding:12px 26px;margin:6px 0 18px;font-weight:700}
.pos b{display:block;font-family:var(--head);font-weight:600;font-size:44px;color:var(--orange);line-height:1}
.ghost{border:2px solid var(--line);background:var(--card);border-radius:14px;padding:12px 20px;font-weight:800;font-size:16px;cursor:pointer}
.rx{display:grid;grid-template-columns:repeat(2,1fr);gap:12px;margin-top:6px}
.rxb{position:relative;min-height:116px;border:2px solid var(--line);background:var(--card);border-radius:22px;cursor:pointer;display:grid;gap:2px;place-items:center;align-content:center;touch-action:manipulation;user-select:none;-webkit-user-select:none}
.rxb:nth-child(5){grid-column:1/3;min-height:100px}
.rxb span{font-size:52px;line-height:1.05;transition:transform .12s}
.rxb small{font-weight:800;font-size:15px;color:var(--muted)}
.rxb:active span,.rxb.pop span{transform:scale(1.3)}
.rxb .n{position:absolute;top:8px;right:12px;font-family:var(--head);font-weight:600;font-size:16px;color:var(--orange);opacity:0;font-style:normal}
.rxb.has .n{opacity:1}
.fl{position:fixed;bottom:110px;font-size:38px;line-height:1;pointer-events:none;z-index:30;animation:up 1.8s ease-out forwards}
@keyframes up{0%{transform:translateY(0) scale(.7);opacity:0}12%{opacity:1}100%{transform:translateY(-320px) scale(1.3);opacity:0}}
.cheerbar{position:fixed;left:max(12px,env(safe-area-inset-left));right:max(12px,env(safe-area-inset-right));bottom:max(12px,env(safe-area-inset-bottom));max-width:536px;margin:0 auto;z-index:25;min-height:66px;border:2px solid #181A2B;border-radius:22px;background:var(--orange);color:#181A2B;font-family:var(--head);font-weight:600;font-size:22px;display:flex;align-items:center;justify-content:center;gap:10px;cursor:pointer;box-shadow:0 6px 0 rgba(24,26,43,.28);touch-action:manipulation}
.cheerbar .em{font-size:30px;line-height:1}
.cheerbar.back{background:var(--yellow)}
.cheerbar:active{transform:translateY(3px);box-shadow:0 3px 0 rgba(24,26,43,.28)}
.cheerbar.pulse{animation:pulse 2.8s ease-in-out infinite}
.cheerbar.away{transform:translateY(160%);transition:transform .2s}
@keyframes pulse{0%,70%,100%{transform:none}80%{transform:scale(1.035)}90%{transform:none}}
.rxb:disabled{opacity:.45}.rxb:disabled{opacity:.45}
[hidden]{display:none!important}
@media (prefers-reduced-motion:reduce){*{transition:none!important}}
</style>
</head>
<body>
<div class="appsw" role="group" aria-label="Appearance">
  <button type="button" data-m="auto" aria-pressed="true">Auto</button><button type="button" data-m="light" aria-pressed="false">Light</button><button type="button" data-m="dark" aria-pressed="false">Dark</button>
</div>
<main class="wrap">
  <div class="eyebrow" id="eyebrow">Testimony</div>
  <section id="share">
    <h1>What has God done for you?</h1>
    <p class="sub" id="sub">Share it in your own words. Long stories are shown in parts.</p>
    <div class="card">
      <span class="lbl">Pick a category</span>
      <div class="pills" id="pills" role="group" aria-label="Category"></div>
      <label class="lbl" for="name">Your name (optional)</label>
      <input type="text" id="name" maxlength="30" placeholder="Leave blank to stay anonymous" autocomplete="given-name">
      <label class="lbl" for="text">Your testimony</label>
      <textarea id="text" placeholder="Type or paste here. Tip: tap the microphone on your keyboard to speak it."></textarea>
      <input class="hp" type="text" id="hp" tabindex="-1" autocomplete="off" aria-hidden="true">
      <div class="count"><span id="wc">0 words</span><span id="lim"></span></div>
      <button class="send" id="send" disabled>Send my testimony</button>
      <div class="msg" id="msg" role="status" aria-live="polite"></div>
    </div>
  </section>

  <section id="thanks" hidden>
    <div class="done">
      <h1>Thank you for sharing</h1>
      <p class="sub" id="tnote"></p>
      <div class="pos" id="tpos" hidden><b id="tnum"></b><span id="teta"></span></div><br>
      <button class="ghost" id="again">Share another</button>
    </div>
  </section>

  <section id="cheer" hidden>
    <h1>Cheer them on</h1>
    <p class="sub" id="cheerSub">Tap to cheer. Your reaction floats up on the big screen.</p>
    <div class="rx" id="rx"></div>
  </section>
</main>
<button class="cheerbar pulse" id="bar" type="button"><span class="em">🙌</span><span class="t">Cheer on the testimonies</span></button>
<noscript><p style="text-align:center">Please turn on JavaScript to share a testimony.</p></noscript>
<script>
(function(){
"use strict";
var $=function(id){return document.getElementById(id)};
var RX=[["smile","😊","Smile"],["clap","👏","Clap"],["love","❤️","Love it"],["hallelujah","🙌","Hallelujah"],["wow","😮","Wow"]];
var cfg={cats:[],reactions:true,maxWords:600,cooldown:20,header:"Testimony"},cat=null,sending=false;
function store(k,v){try{if(v===undefined)return localStorage.getItem(k);localStorage.setItem(k,v)}catch(e){return null}}
var did=store("did");if(!did){did=Math.random().toString(36).slice(2)+Date.now().toString(36);store("did",did)}
function rid(){return Math.random().toString(36).slice(2)+Date.now().toString(36)}
function words(t){t=t.trim();return t?t.split(/\s+/).length:0}
function fmt(s){s=Math.round(s);if(s<60)return s+" seconds";var m=Math.round(s/60);return m+(m===1?" minute":" minutes")}

/* ---- network: retries with a random delay so thousands of phones do not hit the server in step ---- */
function post(path,body){
  return new Promise(function(resolve){
    (function go(n){
      fetch(path,{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify(body)})
        .then(function(r){return r.json().catch(function(){return{}}).then(function(j){return{status:r.status,j:j}})})
        .then(function(x){if((x.status===502||x.status===503||x.status===504)&&n>1)setTimeout(function(){go(n-1)},700+Math.random()*2800);else resolve(x)})
        .catch(function(){if(n>1)setTimeout(function(){go(n-1)},900+Math.random()*3000);else resolve({status:0,j:{}})});
    })(5);
  });
}

/* ---- appearance ---- */
function setMode(m){
  store("mode",m);
  if(m==="auto")document.documentElement.removeAttribute("data-theme");else document.documentElement.setAttribute("data-theme",m);
  [].forEach.call(document.querySelectorAll(".appsw button"),function(b){b.setAttribute("aria-pressed",String(b.dataset.m===m))});
}
[].forEach.call(document.querySelectorAll(".appsw button"),function(b){b.onclick=function(){setMode(b.dataset.m)}});
setMode(store("mode")||"auto");

/* ---- config (categories, header, reactions on/off) ---- */
function renderCats(){
  var box=$("pills");box.textContent="";
  if(cfg.cats.length&&!cfg.cats.some(function(c){return c.k===cat}))cat=cfg.cats[0].k;
  cfg.cats.forEach(function(c){
    var b=document.createElement("button");b.type="button";b.className="pill";b.textContent=c.n;b.setAttribute("aria-pressed",String(c.k===cat));
    b.onclick=function(){cat=c.k;renderCats()};box.appendChild(b);
  });
}
function applyCfg(){
  $("eyebrow").textContent=cfg.header;$("lim").textContent="up to "+cfg.maxWords+" words";renderCats();
  $("sub").textContent="Share it in your own words, up to "+cfg.maxWords+" words. Long stories are shown in parts.";
  [].forEach.call(document.querySelectorAll(".rxb"),function(b){b.disabled=!cfg.reactions});
  renderBar();$("cheerSub").textContent=cfg.reactions?"Tap to cheer. Your reaction floats up on the big screen.":"Reactions are paused for now. Please check back in a moment.";
  check();
}
function loadConfig(){
  fetch("/api/config",{cache:"no-store"}).then(function(r){return r.json()}).then(function(j){cfg=j;applyCfg()}).catch(function(){});
}
loadConfig();setInterval(loadConfig,20000+Math.random()*10000);

/* ---- the big button switches between the form and the cheer screen ---- */
var view="share";
function renderBar(){
  var bar=$("bar"),cheer=view==="cheer";
  bar.hidden=!cheer&&!cfg.reactions;                       // reactions switched off: no Cheer button
  bar.classList.toggle("back",cheer);bar.classList.toggle("pulse",!cheer);
  bar.querySelector(".em").textContent=cheer?"✍️":"🙌";
  bar.querySelector(".t").textContent=cheer?"Back to my testimony":"Cheer on the testimonies";
}
function tab(which){
  view=which;var share=which==="share",sent=!!$("share").dataset.sent;
  $("cheer").hidden=share;$("share").hidden=!share||sent;$("thanks").hidden=!share||!sent;
  renderBar();window.scrollTo(0,0);
}
$("bar").onclick=function(){tab(view==="cheer"?"share":"cheer")};
/* the button steps out of the way while someone is typing, so it never covers the box or the keyboard */
document.addEventListener("focusin",function(e){if(e.target.matches&&e.target.matches("input,textarea"))$("bar").classList.add("away")});
document.addEventListener("focusout",function(){setTimeout(function(){var a=document.activeElement;if(!(a&&a.matches&&a.matches("input,textarea")))$("bar").classList.remove("away")},120)});

/* ---- the form ---- */
function check(){
  var n=words($("text").value),over=n>cfg.maxWords;
  $("wc").textContent=n+" word"+(n===1?"":"s")+(n>0&&n<5?" · write at least 5 words":"");$("wc").className=over?"bad":"";
  $("lim").className=over?"bad":"";
  $("send").disabled=sending||n<5||over||!cat;
}
$("text").addEventListener("input",check);
$("send").onclick=function(){
  if(sending)return;
  var last=+store("last")||0,wait=cfg.cooldown-(Date.now()-last)/1000;
  if(wait>0){$("msg").textContent="Please wait "+Math.ceil(wait)+" seconds before sending another.";return}
  sending=true;$("send").textContent="Sending…";check();$("msg").textContent="";
  var body={did:did,rid:rid(),name:$("name").value,text:$("text").value,cat:cat,hp:$("hp").value};
  post("/api/submit",body).then(function(x){
    sending=false;$("send").textContent="Send my testimony";check();
    if(x.j&&x.j.ok){
      store("last",String(Date.now()));
      $("share").dataset.sent="1";
      $("tnote").textContent=x.j.status==="pending"?"Our team will take a quick look, then your testimony joins the line.":"Your testimony is in the line. Keep an eye on the screen.";
      $("tpos").hidden=x.j.status==="pending"||!x.j.pos;
      $("tnum").textContent="#"+x.j.pos;$("teta").textContent="in line · about "+fmt(x.j.eta)+" to go";
      tab("share");window.scrollTo(0,0);
    }else if(x.status===0||x.status>=500){
      $("msg").textContent="We could not reach the server. Your words are still here. Please tap Send again.";
    }else{
      $("msg").textContent=(x.j&&x.j.error)||"Something went wrong. Please try again.";
    }
  });
};
$("again").onclick=function(){delete $("share").dataset.sent;$("text").value="";$("msg").textContent="";check();tab("share")};

/* ---- reactions: taps are counted here and sent about once a second ---- */
var pending={},times=[];
function floatUp(emoji){
  if(document.querySelectorAll(".fl").length>12)return;
  var f=document.createElement("span");f.className="fl";f.textContent=emoji;
  f.style.right=(16+Math.random()*90)+"px";document.body.appendChild(f);setTimeout(function(){f.remove()},1900);
}
RX.forEach(function(r){
  var b=document.createElement("button");b.type="button";b.className="rxb";b.setAttribute("aria-label",r[2]);
  b.innerHTML='<span>'+r[1]+'</span><small>'+r[2]+'</small><i class="n"></i>';
  var total=0;
  b.onclick=function(){
    var now=Date.now();times=times.filter(function(t){return now-t<1000});
    if(times.length>=6||!cfg.reactions)return;                       // at most 6 taps a second per phone
    times.push(now);pending[r[0]]=(pending[r[0]]||0)+1;
    total++;b.querySelector(".n").textContent="×"+total;b.classList.add("has","pop");setTimeout(function(){b.classList.remove("pop")},140);
    floatUp(r[1]);
  };
  $("rx").appendChild(b);
});
setInterval(function(){
  var counts=pending;pending={};
  if(!Object.keys(counts).length)return;
  fetch("/api/react",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify({did:did,counts:counts})})
    .then(function(r){return r.json()}).then(function(j){if(j&&j.on===false){cfg.reactions=false;applyCfg()}}).catch(function(){});
},1000+Math.random()*400);
renderBar();
check();
})();
</script>
</body>
</html>
'''


# --------------------------------------------------------------------------- #
# Start-up: runs Streamlit on an internal port and serves everything on $PORT
# --------------------------------------------------------------------------- #
_proc = {"p": None, "stop": False}


def start_streamlit():
    env = dict(os.environ, STREAMLIT_BROWSER_GATHER_USAGE_STATS="false")
    return subprocess.Popen(
        [sys.executable, "-m", "streamlit", "run", os.path.join(HERE, "app.py"),
         "--server.port", str(ST_PORT), "--server.address", "127.0.0.1", "--server.headless", "true",
         "--server.enableCORS", "false", "--server.enableXsrfProtection", "false",
         "--server.fileWatcherType", "none", "--browser.gatherUsageStats", "false"],
        cwd=HERE, env=env)


def watch_streamlit():
    """Starts Streamlit and starts it again if it ever stops."""
    while not _proc["stop"]:
        _proc["p"] = start_streamlit()
        _proc["p"].wait()
        if not _proc["stop"]:
            print("Streamlit stopped; starting it again", flush=True)
            time.sleep(2)


def stop_streamlit(*_):
    _proc["stop"] = True
    p = _proc["p"]
    if p and p.poll() is None:
        p.terminate()


def main():
    core.ensure_db(DB_PATH)
    atexit.register(stop_streamlit)
    signal.signal(signal.SIGTERM, lambda *a: (stop_streamlit(), sys.exit(0)))
    threading.Thread(target=watch_streamlit, daemon=True).start()
    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("PORT", "8080")), log_level="warning",
                timeout_keep_alive=30, backlog=4096)


if __name__ == "__main__":
    main()
