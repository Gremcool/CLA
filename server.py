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
           LOADTEST_KEY        secret word that unlocks /stress (the stress-test page) and lets loadtest.py flag its
                               messages as simulated. Leave it unset to switch the stress page off.
"""
import asyncio
import atexit
import hmac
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
BATCH_MAX = 200              # most submissions saved in one database transaction (small, so the screen is never kept waiting)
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


def prepare(batch):
    """The slow part (splitting into parts, counting words), done BEFORE the database is locked."""
    out = []
    for name, text, cat, test in batch:
        try:
            pages = core.paginate(text)
        except Exception:                      # one odd testimony must never fail everybody else's in the same batch
            pages = [text]
        out.append((name, text, cat, test, core.words(text), json.dumps(pages), core.is_flagged(text)))
    return out


def write_batch(prepared):
    """Saves a batch of submissions in ONE short transaction. Returns one result per submission."""
    c = db()
    try:
        c.execute("BEGIN IMMEDIATE")
        s = core.read_settings(c)
        valid = [r[0] for r in c.execute("SELECT key FROM categories WHERE active=1 ORDER BY sort, rowid")]
        n, w, p = c.execute(core.QUEUE_SUMS).fetchone()
        base = max(c.execute("SELECT COALESCE((SELECT seq FROM sqlite_sequence WHERE name='t'),0)").fetchone()[0],
                   c.execute("SELECT COALESCE(MAX(id),0) FROM t").fetchone()[0])
        now, rows, out = time.time(), [], []
        for k, (name, text, cat, test, wc, pages, flagged) in enumerate(prepared, 1):
            if cat not in valid:
                cat = valid[0] if valid else "healing"
            status = "queued" if (s["auto"] and not flagged) else "pending"
            tid = base + k
            rows.append((tid, name, text, cat, status, float(tid), wc, pages, now, 1 if test else 0))
            if status == "queued":
                out.append({"ok": True, "status": "queued", "pos": n + 1, "eta": round(core.eta_secs(n, w, p, s["pace"], s["gap_eff"]))})
                n, w, p = n + 1, w + wc, p + (wc + core.PAGE_WORDS - 1) // core.PAGE_WORDS
            else:
                out.append({"ok": True, "status": "pending", "pos": 0, "eta": 0})
        c.executemany("INSERT INTO t(id,name,text,cat,status,sort_key,words,pages,created,test) VALUES(?,?,?,?,?,?,?,?,?,?)", rows)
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
            prepared = await asyncio.to_thread(prepare, [(b[0], b[1], b[2], b[3]) for b in batch])
            results = await asyncio.to_thread(write_batch, prepared)
            for b, r in zip(batch, results):
                if not b[4].done():
                    b[4].set_result(r)
        except Exception as ex:
            print("save failed:", ex, flush=True)
            for b in batch:
                if not b[4].done():
                    b[4].set_result({"ok": False, "error": "busy", "retry": True})
        await asyncio.sleep(0.02)                       # a breath between batches, so other writers (the screen) get in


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
    test = key_ok(request.headers.get("x-loadtest"))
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


def key_ok(k):
    return bool(LOADTEST_KEY) and hmac.compare_digest(str(k or ""), LOADTEST_KEY)


def clear_test():
    c = db()
    try:
        c.execute("BEGIN IMMEDIATE")
        c.execute("UPDATE engine SET phase='idle', live_id=NULL, page_idx=0 WHERE live_id IN (SELECT id FROM t WHERE test=1)")
        n = c.execute("SELECT COUNT(*) FROM t WHERE test=1").fetchone()[0]
        c.execute("DELETE FROM t WHERE test=1")
        c.execute("COMMIT")
        return n
    except Exception:
        if c.in_transaction:
            c.execute("ROLLBACK")
        raise
    finally:
        c.close()


async def stress_page(request: Request):
    return HTMLResponse(STRESS_HTML, headers={"Cache-Control": "no-store"})


async def api_time(request: Request):
    """The server clock in milliseconds, so several devices can start a test at the same moment."""
    return JSONResponse({"t": time.time() * 1000}, headers={"Cache-Control": "no-store"})


async def api_stress_check(request: Request):
    try:
        data = json.loads(await request.body())
    except ValueError:
        data = {}
    return JSONResponse({"enabled": bool(LOADTEST_KEY), "ok": key_ok(data.get("key"))})


async def api_stress_clear(request: Request):
    try:
        data = json.loads(await request.body())
    except ValueError:
        data = {}
    if not key_ok(data.get("key")):
        return JSONResponse({"ok": False}, status_code=403)
    return JSONResponse({"ok": True, "removed": await asyncio.to_thread(clear_test)})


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


SELF_HEAL = (b'<script>(function(){var bad=0;setInterval(function(){var d=document.querySelector(\'[role="dialog"]\');'
             b'var t=d?(d.innerText||""):"";if(/connection error|websocket|forwardmsg|connection failed/i.test(t))bad++;else bad=0;'
             b'if(bad>=3)location.reload()},2000)})();</script>')


async def proxy_http(request: Request):
    url = UPSTREAM + request.url.path + (("?" + request.url.query) if request.url.query else "")
    headers = {k: v for k, v in request.headers.items() if k.lower() not in HOP}
    screen = request.method == "GET" and request.url.path == "/" and request.query_params.get("view") == "screen"
    if screen:
        headers["accept-encoding"] = "identity"          # so the small page can be read and extended below
    try:
        body = await request.body()
        req = client.build_request(request.method, url, headers=headers, content=body)
        r = await client.send(req, stream=True)
    except (httpx.ConnectError, httpx.ConnectTimeout):
        return HTMLResponse(STARTING, status_code=503)
    if screen and "text/html" in r.headers.get("content-type", ""):
        html = await r.aread()
        await r.aclose()
        html = html.replace(b"</body>", SELF_HEAL + b"</body>", 1)
        keep = {k: v for k, v in r.headers.items() if k.lower() not in {"connection", "keep-alive", "transfer-encoding", "content-length", "content-encoding"}}
        return Response(html, status_code=r.status_code, headers=keep)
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
        Route("/stress", stress_page),
        Route("/api/time", api_time),
        Route("/api/stress/check", api_stress_check, methods=["POST"]),
        Route("/api/stress/clear", api_stress_clear, methods=["POST"]),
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
# The stress-test page (private: needs the LOADTEST_KEY)
# --------------------------------------------------------------------------- #
STRESS_HTML = r'''<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<title>Stress test</title>
<meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover">
<meta name="robots" content="noindex">
<link rel="preconnect" href="https://fonts.googleapis.com"><link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
<link href="https://fonts.googleapis.com/css2?family=Fredoka:wght@400;500;600;700&family=Nunito+Sans:wght@400;600;700;800&display=swap" rel="stylesheet">
<style>
:root{--bg:#F5EFE3;--card:#FFFDF8;--ink:#181A2B;--muted:#555468;--line:#181A2B;--soft2:rgba(24,26,43,.14);--field:#FFFDF8;
 --yellow:#FFC93C;--orange:#FF7A1A;--mint:#7ADFB0;--peri:#9DB4FF;--red:#E5484D;
 --head:'Fredoka','Trebuchet MS',system-ui,sans-serif;--body:'Nunito Sans','Segoe UI',system-ui,-apple-system,sans-serif;color-scheme:light}
@media (prefers-color-scheme:dark){:root:not([data-theme="light"]){--bg:#181A2B;--card:#262A45;--ink:#FFFDF8;--muted:#B7B3C9;--line:rgba(255,253,248,.4);--soft2:rgba(255,253,248,.18);--field:#1D2038;color-scheme:dark}}
:root[data-theme="dark"]{--bg:#181A2B;--card:#262A45;--ink:#FFFDF8;--muted:#B7B3C9;--line:rgba(255,253,248,.4);--soft2:rgba(255,253,248,.18);--field:#1D2038;color-scheme:dark}
*{box-sizing:border-box}
html,body{margin:0;background:var(--bg);color:var(--ink);font-family:var(--body);-webkit-font-smoothing:antialiased}
body{padding:max(14px,env(safe-area-inset-top)) 16px max(40px,env(safe-area-inset-bottom))}
button,input,select{font:inherit;color:inherit}
:focus-visible{outline:3px solid var(--yellow);outline-offset:2px}
.appsw{position:fixed;top:max(10px,env(safe-area-inset-top));right:12px;z-index:20;display:flex;gap:2px;padding:2px;border-radius:99px;background:var(--card);border:2px solid var(--line)}
.appsw button{border:0;border-radius:99px;padding:5px 12px;background:transparent;font-weight:800;font-size:13px;cursor:pointer}
.appsw button[aria-pressed="true"]{background:var(--yellow);color:#181A2B}
.wrap{max-width:760px;margin:0 auto;padding-top:46px}
.eyebrow{font-family:var(--head);font-weight:600;font-size:13px;letter-spacing:.14em;text-transform:uppercase;color:var(--orange);margin:0 0 4px}
h1{font-family:var(--head);font-weight:600;font-size:38px;line-height:1.04;margin:0 0 8px}
h2{font-family:var(--head);font-weight:600;font-size:22px;margin:0 0 10px}
.sub{margin:0 0 16px;color:var(--muted);font-weight:600;font-size:17px;line-height:1.4}
.card{background:var(--card);border:2px solid var(--line);border-radius:20px;padding:16px;margin-bottom:16px}
.warn{background:rgba(255,201,60,.28);border:2px solid var(--line);border-radius:16px;padding:12px 16px;font-weight:700;font-size:15px;line-height:1.45;margin-bottom:16px}
.row{display:flex;flex-wrap:wrap;gap:10px;align-items:center}
.lbl{display:block;font-weight:800;font-size:14px;margin:14px 0 6px}
.lbl:first-child{margin-top:0}
input[type=text],input[type=password],input[type=number]{width:100%;border:2px solid var(--line);border-radius:14px;background:var(--field);padding:11px 14px;font-size:17px;font-weight:700}
input[type=number]{width:130px}
.chip{border:2px solid var(--line);background:var(--card);border-radius:99px;padding:7px 14px;font-weight:800;font-size:15px;cursor:pointer}
.chip[aria-pressed="true"]{background:var(--yellow);color:#181A2B;border-color:#181A2B}
.chk{display:flex;gap:10px;align-items:flex-start;font-weight:700;font-size:16px;margin:10px 0;cursor:pointer}
.chk input{width:22px;height:22px;margin:1px 0 0;accent-color:var(--orange);flex:none}
.chk small{display:block;color:var(--muted);font-weight:600;font-size:14px}
.btn{border:2px solid var(--line);background:var(--card);border-radius:14px;padding:11px 18px;font-weight:800;font-size:16px;cursor:pointer}
.btn.primary{background:var(--yellow);color:#181A2B;border-color:#181A2B;font-family:var(--head);font-weight:600;font-size:20px}
.btn.fire{width:100%;min-height:68px;background:var(--orange);color:#181A2B;border:2px solid #181A2B;border-radius:20px;font-family:var(--head);font-weight:600;font-size:24px;box-shadow:0 6px 0 rgba(24,26,43,.28);margin-top:8px}
.btn.fire:active{transform:translateY(3px);box-shadow:0 3px 0 rgba(24,26,43,.28)}
.btn:disabled{opacity:.45;cursor:not-allowed}
.msg{min-height:22px;margin-top:10px;font-weight:700;font-size:15px;color:#d6334d}
.count{font-family:var(--head);font-weight:700;font-size:96px;line-height:1;text-align:center;color:var(--orange);margin:6px 0}
.cdsub{text-align:center;font-weight:800;color:var(--muted)}
.tiles{display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:12px;margin:12px 0}
.tile{display:flex;align-items:center;gap:12px;border:2px solid var(--line);border-radius:18px;padding:12px;background:var(--card)}
.num{display:grid;place-items:center;min-width:52px;height:52px;padding:0 12px;border-radius:99px;border:2px solid #181A2B;font-family:var(--head);font-weight:700;font-size:22px;color:#181A2B;white-space:nowrap}
.lab{font-weight:800;line-height:1.15}
.bar{height:16px;border-radius:99px;border:2px solid var(--line);overflow:hidden;background:var(--field)}
.bar i{display:block;height:100%;width:0;background:linear-gradient(90deg,var(--orange),var(--yellow));transition:width .15s}
.facts{margin:14px 0 0;padding:0;list-style:none;display:grid;gap:6px;font-weight:700;font-size:15.5px}
.facts b{font-family:var(--head);font-weight:600}
.pill{display:inline-block;border:2px solid #181A2B;border-radius:99px;padding:1px 10px;font-weight:800;font-size:13px;color:#181A2B}
a.btn{text-decoration:none;display:inline-block;color:var(--ink)}
[hidden]{display:none!important}
@media (prefers-reduced-motion:reduce){*{transition:none!important}}
</style>
</head>
<body>
<div class="appsw" role="group" aria-label="Appearance">
  <button type="button" data-m="auto" aria-pressed="true">Auto</button><button type="button" data-m="light" aria-pressed="false">Light</button><button type="button" data-m="dark" aria-pressed="false">Dark</button>
</div>
<main class="wrap">
  <div class="eyebrow">Private tool</div>
  <h1>Stress test</h1>
  <p class="sub">Pretend to be a crowd of phones. Every message is flagged as a test, so one tap on “Remove simulated” in the admin page clears them.</p>

  <section class="card" id="lock">
    <h2>Unlock</h2>
    <label class="lbl" for="key">Test key (the LOADTEST_KEY variable in Railway)</label>
    <input type="password" id="key" autocomplete="off" placeholder="Type the key">
    <div class="row" style="margin-top:12px"><button class="btn primary" id="unlock" type="button">Unlock</button></div>
    <div class="msg" id="lockmsg" role="status" aria-live="polite"></div>
  </section>

  <div id="tool" hidden>
    <div class="warn">This sends real requests to the real queue, and the testimonies show on the projected screen like any others. Only run it when you are ready to watch the screen, and clear them afterwards. Run it from a different device than the projector, so the projector&rsquo;s browser is not kept busy.</div>

    <section class="card">
      <h2>1. How many phones?</h2>
      <div class="row" id="presets" role="group" aria-label="Number of phones"></div>
      <label class="lbl" for="n">Or type a number (1 to 5000)</label>
      <input type="number" id="n" min="1" max="5000" value="100">
      <div class="msg" id="nwarn" style="color:var(--muted)"></div>
    </section>

    <section class="card">
      <h2>2. What does each phone do?</h2>
      <label class="chk"><input type="checkbox" id="oTest" checked><span>Send a testimony<small>Each phone sends one, with its own name, category and text.</small></span></label>
      <label class="chk"><input type="checkbox" id="oLong" checked><span>Include a few long testimonies<small>About 1 in 12 is a long story that shows in several parts.</small></span></label>
      <label class="chk"><input type="checkbox" id="oRx" checked><span>Tap reactions afterwards<small>Each phone sends a few batches of 😊 👏 ❤️ 🙌 😮, like the Cheer button.</small></span></label>
      <label class="lbl" for="batches">Reaction batches per phone</label>
      <input type="number" id="batches" min="1" max="20" value="3">
    </section>

    <section class="card">
      <h2>3. When?</h2>
      <div class="row" role="group" aria-label="Timing">
        <button class="chip" type="button" data-t="now" aria-pressed="true">All at the same instant (after 3-2-1)</button>
        <button class="chip" type="button" data-t="sync" aria-pressed="false">Synced start across devices</button>
        <button class="chip" type="button" data-t="spread" aria-pressed="false">Spread out</button>
      </div>
      <p class="sub" id="tnote" style="margin:12px 0 0;font-size:15px"></p>
      <div id="spreadBox" hidden><label class="lbl" for="spread">Spread over how many seconds?</label><input type="number" id="spread" min="1" max="600" value="10"></div>
      <div class="msg" id="clock" style="color:var(--muted)"></div>
    </section>

    <button class="btn fire" id="fire" type="button">🔥 Fire</button>
    <div class="msg" id="firemsg" role="status" aria-live="polite"></div>

    <section class="card" id="cdbox" hidden>
      <div class="cdsub">Firing in</div>
      <div class="count" id="cd">3</div>
      <div class="cdsub" id="cdat"></div>
      <div class="row" style="justify-content:center;margin-top:10px"><button class="btn" id="cancel" type="button">Cancel</button></div>
    </section>

    <section class="card" id="res" hidden>
      <h2 id="rtitle">Results</h2>
      <div class="bar" aria-hidden="true"><i id="rbar"></i></div>
      <div class="tiles">
        <div class="tile"><span class="num" style="background:#7ADFB0" id="rSaved">0</span><span class="lab">saved</span></div>
        <div class="tile"><span class="num" style="background:#FF7A1A" id="rFail">0</span><span class="lab">failed</span></div>
        <div class="tile"><span class="num" style="background:#FFC93C" id="rRetry">0</span><span class="lab">retries</span></div>
        <div class="tile"><span class="num" style="background:#9DB4FF" id="rRx">0</span><span class="lab">reaction requests ok</span></div>
      </div>
      <ul class="facts" id="facts"></ul>
      <div class="row" style="margin-top:16px">
        <button class="btn" id="again" type="button">Fire again</button>
        <button class="btn" id="clear" type="button">Remove simulated messages</button>
        <a class="btn" href="/?view=operator" target="_blank" rel="noopener">Open the admin page</a>
      </div>
      <div class="msg" id="clearmsg" style="color:var(--muted)"></div>
    </section>
  </div>
</main>
<script>
(function(){
"use strict";
var $=function(id){return document.getElementById(id)};
var key=(function(){try{return localStorage.getItem("stresskey")||""}catch(e){return ""}})(),offset=0,rtt=0,mode="now",cats=["healing"],pending=null,run=null;
function sleep(ms){return new Promise(function(r){setTimeout(r,ms)})}
function pick(a){return a[Math.floor(Math.random()*a.length)]}
function serverNow(){return Date.now()+offset}
function clockText(ms){return new Date(ms).toISOString().slice(11,23)}

/* ---- appearance ---- */
function setMode(m){
  try{localStorage.setItem("mode",m)}catch(e){}
  if(m==="auto")document.documentElement.removeAttribute("data-theme");else document.documentElement.setAttribute("data-theme",m);
  [].forEach.call(document.querySelectorAll(".appsw button"),function(b){b.setAttribute("aria-pressed",String(b.dataset.m===m))});
}
[].forEach.call(document.querySelectorAll(".appsw button"),function(b){b.onclick=function(){setMode(b.dataset.m)}});
try{setMode(localStorage.getItem("mode")||"auto")}catch(e){setMode("auto")}

/* ---- unlock ---- */
function unlocked(){
  $("lock").hidden=true;$("tool").hidden=false;
  fetch("/api/config",{cache:"no-store"}).then(function(r){return r.json()}).then(function(j){if(j.cats&&j.cats.length)cats=j.cats.map(function(c){return c.k})}).catch(function(){});
  syncClock();
}
function tryKey(k){
  return fetch("/api/stress/check",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify({key:k})}).then(function(r){return r.json()});
}
$("unlock").onclick=function(){
  tryKey($("key").value).then(function(j){
    if(!j.enabled){$("lockmsg").textContent="The stress test is switched off. Add a LOADTEST_KEY variable in Railway to turn it on.";return}
    if(!j.ok){$("lockmsg").textContent="That key is not right.";return}
    key=$("key").value;try{localStorage.setItem("stresskey",key)}catch(e){}unlocked();
  }).catch(function(){$("lockmsg").textContent="Could not reach the server."});
};
$("key").addEventListener("keydown",function(e){if(e.key==="Enter")$("unlock").click()});
if(key)tryKey(key).then(function(j){if(j.ok)unlocked();else{try{localStorage.removeItem("stresskey")}catch(e){}}}).catch(function(){});

/* ---- clock sync: lets several devices fire at the same moment ---- */
async function syncClock(){
  var best=null;
  for(var i=0;i<7;i++){
    var c0=Date.now(),t0=performance.now();
    try{
      var j=await (await fetch("/api/time",{cache:"no-store"})).json(),r=performance.now()-t0;
      var off=j.t-(c0+r/2);
      if(!best||r<best.r)best={r:r,off:off};
    }catch(e){}
    await sleep(60);
  }
  if(best){offset=best.off;rtt=best.r;$("clock").textContent="Clock synced with the server (within about "+Math.max(1,Math.round(rtt/2))+" ms).";}
  else $("clock").textContent="Could not sync the clock.";
}

/* ---- settings ---- */
var PRESETS=[100,500,1000,4000];
PRESETS.forEach(function(v){
  var b=document.createElement("button");b.type="button";b.className="chip";b.textContent=String(v);b.setAttribute("aria-pressed",String(v===100));
  b.onclick=function(){$("n").value=v;nchange()};$("presets").appendChild(b);
});
function nchange(){
  var n=+$("n").value||0;
  [].forEach.call($("presets").children,function(b){b.setAttribute("aria-pressed",String(+b.textContent===n))});
  $("nwarn").textContent=n>200?"A single browser sends about 100 to 250 requests truly in parallel. The rest start the moment a slot frees up, a fraction of a second later. For a harder test, use “Synced start” on several devices, or the loadtest.py script.":"";
}
$("n").addEventListener("input",nchange);
var NOTES={now:"A 3-2-1 countdown, then every phone sends in the same instant.",
  sync:"Open this page on several devices (or tabs) and tap Fire on each before the next 10-second mark of the server clock. They all send on that mark, to the millisecond.",
  spread:"Phones send at random moments over the time you choose. A gentler test."};
function setT(t){
  mode=t;
  [].forEach.call(document.querySelectorAll("[data-t]"),function(b){b.setAttribute("aria-pressed",String(b.dataset.t===t))});
  $("tnote").textContent=NOTES[t];$("spreadBox").hidden=t!=="spread";
}
[].forEach.call(document.querySelectorAll("[data-t]"),function(b){b.onclick=function(){setT(b.dataset.t)}});
setT("now");nchange();

/* ---- the test texts ---- */
var SHORT=[
 "God healed my mother after months in the hospital and the whole family is rejoicing today.",
 "I lost my job in March and this week a new one came through, exactly when the rent was due.",
 "After seven years of waiting, my wife and I welcomed our baby girl on Tuesday. Every prayer was heard.",
 "We were travelling at night when a tyre burst and the car stopped inches from the barrier. Nobody was hurt.",
 "I passed my final exams after failing twice. I almost gave up, but this church kept praying for me.",
 "I was promoted this month after six years in the same position. Thank you, Lord, for opening that door.",
 "My son needed school fees by Friday and we had nothing. On Thursday evening a payment arrived, the exact amount.",
 "I forgave my brother this year after ten years of silence. Yesterday we shared a meal together for the first time."];
var LONG="I finally paid off the last of my debts this week. Four years ago I owed more than I earned in a year. God taught me how to walk out of it. I want to encourage anyone who feels trapped: begin with one small step, keep praying, and do not hide it from your family. My wife and I made a plan, we stopped spending on things we did not need, and we gave our tithe even when it was hard. Some months we had nothing left and still the lights stayed on and the children ate. Then a contract came that doubled my income. Today the envelope that says paid in full is on our fridge, and every time I see it I say thank you. If you are in the middle of it right now, keep going. The season changes.";

/* ---- firing ---- */
function readOpts(){
  return {n:Math.max(1,Math.min(5000,+$("n").value||100)),test:$("oTest").checked,long:$("oLong").checked,rx:$("oRx").checked,
          batches:Math.max(1,Math.min(20,+$("batches").value||3)),spread:mode==="spread"?Math.max(1,Math.min(600,+$("spread").value||10)):0};
}
$("fire").onclick=function(){
  var o=readOpts();
  if(!o.test&&!o.rx){$("firemsg").textContent="Pick at least one thing for the phones to do.";return}
  $("firemsg").textContent="";
  var now=serverNow(),at;
  if(mode==="sync")at=Math.ceil((now+4000)/10000)*10000;else at=now+3000;
  pending={at:at,o:o,cancelled:false};
  $("cdbox").hidden=false;$("res").hidden=true;$("fire").disabled=true;
  $("cdat").textContent=mode==="sync"?"Everyone who tapped Fire sends at "+clockText(at).slice(0,8)+" (server clock)":"";
  tickCountdown();
};
$("cancel").onclick=function(){if(pending)pending.cancelled=true;pending=null;$("cdbox").hidden=true;$("fire").disabled=false};
function tickCountdown(){
  var p=pending;if(!p||p.cancelled)return;
  var left=p.at-serverNow();
  $("cd").textContent=String(Math.max(0,Math.ceil(left/1000)));
  if(left>40){setTimeout(tickCountdown,Math.min(left-35,100));return}
  while(serverNow()<p.at){}                       // the last few milliseconds: wait without sleeping, to land on the mark
  pending=null;$("cdbox").hidden=true;go(p.o,serverNow());
}

function go(o,firedAt){
  var r={id:Math.random().toString(36).slice(2,8),o:o,firedAt:firedAt,t0:performance.now(),started:[],lat:[],saved:0,failed:0,retries:0,errors:{},
         rxOk:0,rxFail:0,done:0,inflight:0,peak:0,finished:false,end:0};
  run=r;$("res").hidden=false;$("rtitle").textContent="Running…";$("clearmsg").textContent="";
  var tasks=[];
  for(var i=0;i<o.n;i++){                          // every phone starts its first request in this one loop, in the same instant
    if(o.spread)tasks.push(sleep(Math.random()*o.spread*1000).then(phone.bind(null,i,r)));else tasks.push(phone(i,r));
  }
  Promise.all(tasks).then(function(){r.finished=true;r.end=performance.now();render()});
  var iv=setInterval(function(){render();if(r.finished)clearInterval(iv)},150);
}
function track(r,d){r.inflight+=d;if(r.inflight>r.peak)r.peak=r.inflight}
async function phone(i,r){
  var o=r.o,did="stress-"+r.id+"-"+i;
  if(o.test){
    var body=JSON.stringify({did:did,rid:did+"-r",name:"Test "+String(i+1).padStart(3,"0"),text:"[Test "+(i+1)+"] "+((o.long&&Math.random()<0.08)?LONG:pick(SHORT)),cat:pick(cats)});
    var t0=performance.now(),ok=false;r.started.push(t0);
    for(var a=0;a<5&&!ok;a++){
      try{
        track(r,1);
        var resp=await fetch("/api/submit",{method:"POST",headers:{"Content-Type":"application/json","X-Loadtest":key},body:body});
        track(r,-1);
        var j=await resp.json().catch(function(){return{}});
        if(resp.ok&&j.ok){ok=true;break}
        if(resp.status===502||resp.status===503||resp.status===504){r.retries++;await sleep(700+Math.random()*2800);continue}
        r.errors[resp.status]=(r.errors[resp.status]||0)+1;break;
      }catch(e){track(r,-1);r.retries++;await sleep(900+Math.random()*3000)}
    }
    r.lat.push(performance.now()-t0);if(ok)r.saved++;else r.failed++;
  }
  if(o.rx){
    for(var b=0;b<o.batches;b++){
      await sleep(1000+Math.random()*400);
      try{
        track(r,1);
        var rr=await fetch("/api/react",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify({did:did,counts:{clap:1+Math.floor(Math.random()*4),love:Math.floor(Math.random()*3),hallelujah:Math.floor(Math.random()*2)}})});
        track(r,-1);
        if(rr.ok)r.rxOk++;else r.rxFail++;
      }catch(e){track(r,-1);r.rxFail++}
    }
  }
  r.done++;
}
function q(a,p){return a.length?a[Math.min(a.length-1,Math.floor(a.length*p))]:0}
function ms(x){return x>=1000?(x/1000).toFixed(2)+" s":Math.round(x)+" ms"}
function render(){
  var r=run;if(!r)return;
  $("rSaved").textContent=r.saved;$("rFail").textContent=r.failed;$("rRetry").textContent=r.retries;$("rRx").textContent=r.rxOk;
  $("rbar").style.width=(r.done/r.o.n*100)+"%";
  var lat=r.lat.slice().sort(function(a,b){return a-b}),f=[];
  var sp=r.started.length?Math.max.apply(null,r.started)-Math.min.apply(null,r.started):0;
  if(r.o.test){
    f.push("<li><b>Burst:</b> "+r.started.length+" requests started within "+(sp<1?"under 1 ms":ms(sp))+(r.o.spread?" (spread on purpose)":"")+".</li>");
    f.push("<li><b>Most requests in flight at once (from this browser):</b> "+r.peak+".</li>");
    if(lat.length)f.push("<li><b>Time to be saved:</b> median "+ms(q(lat,.5))+" · slowest 5% over "+ms(q(lat,.95))+" · slowest "+ms(lat[lat.length-1])+".</li>");
    var errs=Object.keys(r.errors);if(errs.length)f.push("<li><b>Errors:</b> "+errs.map(function(k){return k+" × "+r.errors[k]}).join(", ")+".</li>");
  }
  if(r.o.rx)f.push("<li><b>Reaction requests:</b> "+r.rxOk+" ok, "+r.rxFail+" failed.</li>");
  f.push("<li><b>Fired at</b> "+clockText(r.firedAt)+" (server clock).</li>");
  if(r.finished){
    $("rtitle").textContent=(r.failed||r.rxFail)?"Finished, with some failures":"Finished: everything went through";
    f.push("<li><b>Total time:</b> "+ms(r.end-r.t0)+".</li>");$("fire").disabled=false;
  }
  $("facts").innerHTML=f.join("");
}
$("again").onclick=function(){$("fire").click();window.scrollTo(0,document.body.scrollHeight)};
$("clear").onclick=function(){
  $("clearmsg").textContent="Removing…";
  fetch("/api/stress/clear",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify({key:key})})
    .then(function(r){return r.json()}).then(function(j){$("clearmsg").textContent=j.ok?("Removed "+j.removed+" simulated messages."):"Could not remove them."})
    .catch(function(){$("clearmsg").textContent="Could not reach the server."});
};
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
         "--server.fileWatcherType", "none", "--browser.gatherUsageStats", "false",
         "--server.enableStaticServing", "true",           # pictures are served as files, not inside every message
         "--global.minCachedMessageSize", "1000000000"],  # switch off Streamlit's message cache (source of "Cached ForwardMsg MISS")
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
    os.makedirs(os.path.join(HERE, "static", "art"), exist_ok=True)       # Streamlit only serves static/ if it exists at start-up
    os.makedirs(os.path.join(HERE, "static", "logo"), exist_ok=True)
    os.makedirs(os.path.join(HERE, "static", "qr"), exist_ok=True)
    atexit.register(stop_streamlit)
    signal.signal(signal.SIGTERM, lambda *a: (stop_streamlit(), sys.exit(0)))
    threading.Thread(target=watch_streamlit, daemon=True).start()
    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("PORT", "8080")), log_level="warning",
                timeout_keep_alive=30, backlog=4096)


if __name__ == "__main__":
    main()
