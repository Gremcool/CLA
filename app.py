"""
Testimony Wall for Streamlit
============================
One app, three pages, chosen with the ?view= part of the address:

  /?view=submit    phones (this is what the QR code opens)
  /?view=screen    the full-screen display for the projector / ProPresenter
  /?view=operator  the media-desk console (queue, pause, skip, review)

All testimonies live in one SQLite file, so 100 people can send at once and the
screen still shows them one at a time, in the order they arrived.

Run it:      streamlit run app.py
Settings:    PUBLIC_URL     address people reach the app on (used for the QR code)
             OPERATOR_PIN   optional PIN for the operator page
             TESTIMONY_DB   path of the database file (default: testimonies.db)
"""
import base64
import csv
import hashlib
import html as _html
import hmac
import io
import json
import math
import os
import random
import re
import secrets
import sqlite3
import sys
import time
from contextlib import contextmanager
from functools import lru_cache

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "vendor"))

import streamlit as st

from core import (QUEUE_SUMS, eta_secs, BLOCKED, DEFAULT_CATS, DEFAULTS, MAX_WORDS, PAGE_WORDS, REACTION_LABELS, REACTIONS, SCHEMA,
                  SEND_COOLDOWN, ensure_db, is_flagged, paginate, queue_estimate, read_settings, words)

st.set_page_config(
    page_title="Testimony Wall",
    page_icon="🕊️",
    layout="wide",
    initial_sidebar_state="collapsed",
)

# --------------------------------------------------------------------------- #
# Settings
# --------------------------------------------------------------------------- #
def _secret(name, default=""):
    try:
        return str(st.secrets[name])
    except Exception:
        return os.environ.get(name, default)


DB_PATH = _secret("TESTIMONY_DB", "testimonies.db")
PUBLIC_URL = _secret("PUBLIC_URL", "http://localhost:8501").rstrip("/")
OPERATOR_PIN = _secret("OPERATOR_PIN", "")

MAX_LOGO = 600 * 1024    # largest logo file the admin can upload
BACKUP_DIR = _secret("BACKUP_DIR", "backups")

MAX_CATS = 12
POOLS = {
    "healing": ["sunrise", "meadow", "mist", "forest", "clouds"],
    "provision": ["savanna", "meadow", "sunrise", "ocean"],
    "salvation": ["beams", "stained", "clouds", "sunrise"],
    "breakthrough": ["mist", "aurora", "ocean", "sunrise", "clouds"],
    "thanks": ["clouds", "savanna", "night", "forest", "ocean"],
    "protection": ["mist", "forest", "stained", "beams", "night"],
    "promotion": ["sunrise", "clouds", "meadow", "savanna", "aurora"],
}   # categories the admin adds themselves use any backdrop
# --------------------------------------------------------------------------- #
# Database
# --------------------------------------------------------------------------- #
ENGINE_COLS = ["phase", "live_id", "page_idx", "t0", "dur", "gap_dur",
               "last_name", "scene", "prev_scene", "paused_at", "last_seen"]


@st.cache_resource
def init_db():
    return ensure_db(DB_PATH)


@contextmanager
def conn(write=False, timeout=15):
    init_db()
    c = sqlite3.connect(DB_PATH, timeout=timeout, isolation_level=None)
    c.row_factory = sqlite3.Row
    try:
        if write:
            c.execute("BEGIN IMMEDIATE")
        yield c
        if write:
            c.execute("COMMIT")
    except Exception:
        if c.in_transaction:
            c.execute("ROLLBACK")
        raise
    finally:
        c.close()


def get_settings(c):
    return read_settings(c)


def put_setting(c, k, v):
    c.execute("INSERT INTO settings(k,v) VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v", (k, str(v)))


def load_engine(c):
    return dict(c.execute("SELECT * FROM engine WHERE id=1").fetchone())


def save_engine(c, e):
    c.execute("UPDATE engine SET " + ",".join(f"{k}=?" for k in ENGINE_COLS) + " WHERE id=1",
              [e[k] for k in ENGINE_COLS])


def get_t(c, tid):
    r = c.execute("SELECT * FROM t WHERE id=?", (tid,)).fetchone()
    return dict(r) if r else None


def first_queued(c):
    r = c.execute("SELECT * FROM t WHERE status='queued' ORDER BY sort_key, id LIMIT 1").fetchone()
    return dict(r) if r else None


def get_cats(active_only=True):
    """Ordered {key: (label, colour)}."""
    with conn() as c:
        q = "SELECT * FROM categories " + ("WHERE active=1 " if active_only else "") + "ORDER BY sort, rowid"
        return {r["key"]: (r["label"], r["color"]) for r in c.execute(q)}


def cat_info(key, allc=None):
    allc = allc if allc is not None else get_cats(False)
    return allc.get(key, (key.replace("-", " ").title(), "#9ca3af"))


def category_usage():
    with conn() as c:
        return {r["cat"]: r["n"] for r in c.execute("SELECT cat, COUNT(*) n FROM t GROUP BY cat")}


def cmd_cat_edit(key):
    ss = st.session_state
    label = (ss.get(f"cl_{key}") or "").strip()[:24]
    color = ss.get(f"cc_{key}") or ""
    active = 1 if ss.get(f"ca_{key}", True) else 0
    with conn(True) as c:
        old = c.execute("SELECT * FROM categories WHERE key=?", (key,)).fetchone()
        if not old:
            return
        if not label or not re.fullmatch(r"#[0-9a-fA-F]{6}", color):
            ss[f"cl_{key}"] = old["label"]
            return
        if c.execute("SELECT 1 FROM categories WHERE lower(label)=lower(?) AND key!=?", (label, key)).fetchone():
            ss["cat_msg"] = "Another category already uses that name."
            ss[f"cl_{key}"] = old["label"]
            return
        if not active and c.execute("SELECT COUNT(*) FROM categories WHERE active=1 AND key!=?", (key,)).fetchone()[0] == 0:
            ss["cat_msg"] = "Keep at least one category visible."
            ss[f"ca_{key}"] = True
            return
        c.execute("UPDATE categories SET label=?, color=?, active=? WHERE key=?", (label, color, active, key))


def cmd_cat_add():
    ss = st.session_state
    label = (ss.get("new_cat_name") or "").strip()[:24]
    color = ss.get("new_cat_color") or "#f472b6"
    if len(label) < 2:
        ss["cat_msg"] = "Please type a name for the new category."
        return
    with conn(True) as c:
        if c.execute("SELECT COUNT(*) FROM categories").fetchone()[0] >= MAX_CATS:
            ss["cat_msg"] = f"You can have up to {MAX_CATS} categories. Hide or delete one first."
            return
        if c.execute("SELECT 1 FROM categories WHERE lower(label)=lower(?)", (label,)).fetchone():
            ss["cat_msg"] = "That category already exists."
            return
        base = re.sub(r"[^a-z0-9]+", "-", label.lower()).strip("-") or "category"
        key, n = base, 2
        while c.execute("SELECT 1 FROM categories WHERE key=?", (key,)).fetchone():
            key, n = f"{base}-{n}", n + 1
        top = c.execute("SELECT COALESCE(MAX(sort),-1) FROM categories").fetchone()[0]
        c.execute("INSERT INTO categories VALUES(?,?,?,?,1)", (key, label, color, top + 1))
    ss["new_cat_name"] = ""
    ss["cat_msg"] = f"Added \u201c{label}\u201d. It now appears on phones."


def cmd_cat_move(key):
    with conn(True) as c:
        rows_ = c.execute("SELECT key FROM categories ORDER BY sort, rowid").fetchall()
        keys = [r["key"] for r in rows_]
        i = keys.index(key) if key in keys else 0
        if i > 0:
            keys[i - 1], keys[i] = keys[i], keys[i - 1]
            for n, k in enumerate(keys):
                c.execute("UPDATE categories SET sort=? WHERE key=?", (n, k))


def cmd_cat_delete(key):
    ss = st.session_state
    with conn(True) as c:
        if c.execute("SELECT COUNT(*) FROM t WHERE cat=?", (key,)).fetchone()[0]:
            ss["cat_msg"] = "That category has testimonies. Hide it instead."
            return
        if c.execute("SELECT COUNT(*) FROM categories").fetchone()[0] <= 1:
            ss["cat_msg"] = "Keep at least one category."
            return
        c.execute("DELETE FROM categories WHERE key=?", (key,))


# --------------------------------------------------------------------------- #
# Text helpers: counting words and splitting long testimonies into parts
# --------------------------------------------------------------------------- #
def page_secs(page, pace):
    return max(5.0, words(page) / pace + 2.2)


def read_secs(pages, pace):
    return sum(page_secs(p, pace) for p in pages)


def fmt_secs(s):
    s = int(round(s))
    return f"{s}s" if s < 60 else f"{s // 60}m" + (f" {s % 60}s" if s % 60 else "")


def font_k(w):
    return 5.6 if w <= 12 else 4.6 if w <= 22 else 3.9 if w <= 30 else 3.45 if w <= 40 else 3.1


# --------------------------------------------------------------------------- #
# Queue commands (used by the phone page and the operator page)
# --------------------------------------------------------------------------- #
def add_testimony(name, text, cat):
    text = text.strip()
    name = (name or "").strip()[:30] or "Anonymous"
    flagged = is_flagged(text)
    valid = get_cats()
    if cat not in valid:
        cat = next(iter(valid), "healing")
    with conn(True) as c:
        s = get_settings(c)
        status = "queued" if (s["auto"] and not flagged) else "pending"
        cur = c.execute(
            "INSERT INTO t(name,text,cat,status,sort_key,words,pages,created) VALUES(?,?,?,?,0,?,?,?)",
            (name, text, cat, status, words(text), json.dumps(paginate(text)), time.time()))
        tid = cur.lastrowid
        c.execute("UPDATE t SET sort_key=id WHERE id=?", (tid,))
        pos, eta = queue_position(c, tid, s)
    return {"id": tid, "status": status, "pos": pos, "eta": eta}


def queue_position(c, tid, s):
    """(position in line, rough seconds to wait). Uses totals, so it stays fast with thousands waiting."""
    row = c.execute("SELECT status FROM t WHERE id=?", (tid,)).fetchone()
    if not row or row[0] != "queued":
        return 0, 0
    pos, eta = queue_estimate(c, tid, s["pace"], s["gap_eff"])
    e = load_engine(c)
    if e["phase"] == "show" and e["live_id"]:                       # plus what is left of the testimony on screen
        live = get_t(c, e["live_id"])
        left = read_secs(json.loads(live["pages"]), s["pace"]) - elapsed_in(e, live, s, time.time())
        eta += max(0, left) + s["gap_eff"]
    return pos, eta


def elapsed_in(e, live, s, now):
    pages = json.loads(live["pages"])
    done = sum(page_secs(p, s["pace"]) for p in pages[: e["page_idx"]])
    ref = now if s["running"] else e["paused_at"]
    return done + max(0.0, min(e["dur"], ref - e["t0"]))


def cmd_toggle_run():
    now = time.time()
    with conn(True) as c:
        s, e = get_settings(c), load_engine(c)
        if s["running"]:
            e["paused_at"] = now
            put_setting(c, "running", 0)
        else:
            e["t0"] += now - (e["paused_at"] or now)
            e["last_seen"] = now
            put_setting(c, "running", 1)
        save_engine(c, e)


def cmd_skip():
    now = time.time()
    with conn(True) as c:
        s, e = get_settings(c), load_engine(c)
        if not s["running"]:
            e["last_seen"] = now
            put_setting(c, "running", 1)
        if e["phase"] == "show" and e["live_id"]:
            finish_live(c, e, get_t(c, e["live_id"]), s, now)
        elif e["phase"] == "gap":
            e["phase"] = "idle"
        save_engine(c, e)


def cmd_adjust(seconds):
    """seconds > 0 shortens what is on screen by that long; seconds < 0 adds time.
    It only ever changes the part (or pause) that is showing now, so it can never skip several testimonies at once."""
    with conn(True, timeout=5) as c:
        now = time.time()
        s, e = get_settings(c), load_engine(c)
        if e["phase"] == "show":
            total = e["dur"]
        elif e["phase"] == "gap":
            total = e["gap_dur"]
        else:
            return
        ref = now if s["running"] else (e["paused_at"] or now)
        remaining = total - (ref - e["t0"])
        new_left = min(300.0, max(0.3, remaining - seconds))
        e["t0"] = ref - (total - new_left)
        save_engine(c, e)


def cmd_front(tid):
    with conn(True) as c:
        m = c.execute("SELECT MIN(sort_key) FROM t WHERE status='queued'").fetchone()[0] or 0
        c.execute("UPDATE t SET sort_key=? WHERE id=?", (m - 1, tid))


def cmd_set_status(tid, status):
    with conn(True) as c:
        c.execute("UPDATE t SET status=? WHERE id=?", (status, tid))


def cmd_approve_all():
    with conn(True) as c:
        c.execute("UPDATE t SET status='queued' WHERE status='pending'")


def cmd_setting(key, state_key, cast=str):
    with conn(True) as c:
        put_setting(c, key, int(st.session_state[state_key]) if cast is bool else st.session_state[state_key])


SAMPLES = [
    ("healing", "Three months ago the doctors told us my mother might not walk again. This morning she walked down the aisle to her seat. God is faithful and we are still in awe."),
    ("provision", "I lost my job in March and we were down to our last bag of maize flour. Last week a stranger from this church paid our rent and a new job came through on Monday. Thank you, Jesus."),
    ("salvation", "I came to this church only to drop off my sister. I stayed for the service, and for the first time in twenty years I wept and gave my life to Christ."),
    ("breakthrough", "After seven years of waiting, my wife and I welcomed our baby girl on Tuesday. Every prayer was heard."),
    ("thanks", "Thank you, God, for bringing me safely through the accident. The car is gone but I walked out without a scratch."),
    ("healing", "My daughter had fever for nine days and the hospital could not find the cause. We prayed all night, and by morning she was laughing and asking for breakfast."),
    ("protection", "A truck lost control and crashed right where I had been standing a moment earlier. I walked away without a scratch. God covered me."),
    ("promotion", "After six years in the same position I was promoted this month, with a team of my own. Thank you, Lord, for opening that door."),
    ("breakthrough", "I passed my final exams after failing twice. I almost gave up, but this church kept telling me God was not finished."),
    ("provision", "We planted in faith when the rains were late. The harvest this season was the best our family has ever had."),
    ("breakthrough", "I forgave my brother this year after ten years of silence. Yesterday we shared a meal together for the first time. Forgiveness is a miracle too. "
                     "For a long time I thought I was waiting for him to apologise. What I was really waiting for was permission to let go. "
                     "One Sunday the pastor said that bitterness is a prison we build for someone else and then live in ourselves, and I wrote down those words on my bulletin. "
                     "I called him that same week. We were both nervous. We talked about nothing for ten minutes and then he cried and so did I. "
                     "Thank you, God, for giving me my brother back."),
]
SAMPLES += [
    ("healing", "My knee had troubled me for two years and I could not kneel to pray. This week I knelt for the whole service and stood up without pain."),
    ("provision", "The landlord gave us until Friday. On Thursday morning an old friend we had not heard from in years sent exactly what we needed. God is never late."),
    ("salvation", "I grew up in this church but never made it my own. Last Sunday I stood up and gave my life to Jesus, and my mother cried with joy."),
    ("thanks", "I want to thank God for my children. Two of them are away at school and every term the fees have been paid in ways I cannot explain."),
    ("protection", "We were travelling at night when a tyre burst on the highway. The car spun and stopped inches from the barrier. Nobody was hurt. Glory to God."),
    ("promotion", "I applied for the position without hope because I had no connections. They called me yesterday and the job is mine. God opened that door."),
    ("breakthrough", "For eleven years I could not speak in front of people. Last month I led the youth meeting and the room was silent, listening. Thank you, Jesus."),
    ("healing", "The doctors found a shadow on my scan. We fasted and prayed as a family and the second scan came back completely clear."),
    ("thanks", "Thank you, Lord, for this church. When my husband died, you carried me through every week with meals, visits and prayers."),
    ("provision", "Our small shop was close to closing. A new customer came in, ordered in bulk, and told me he found us because God told him to. We are open and growing."),
    ("protection", "Robbers came to our compound while we slept. The dogs never barked and the gate held. In the morning we found their tools left behind. God protected us."),
    ("promotion", "After years of being overlooked, I was named head of department this month. I did not push for it. I only prayed and kept working faithfully."),
    ("breakthrough", "I finally paid off the last of my debts this week. Four years ago I owed more than I earned in a year. God taught me how to walk out of it. "
                     "I want to encourage anyone who feels trapped: begin with one small step, keep praying, and do not hide it from your family. "
                     "My wife and I made a plan, we stopped spending on things we did not need, and we gave our tithe even when it was hard. "
                     "Some months we had nothing left and still the lights stayed on and the children ate. Then a contract came that doubled my income. "
                     "Today the envelope that says paid in full is on our fridge, and every time I see it I say thank you."),
]
NAMES = ["Grace W.", "Brian O.", "Mary A.", "Kevin M.", "Faith N.", "Joseph K.", "Esther A.", "Peter O.",
         "Lydia N.", "Samuel T.", "Ruth A.", "David O.", "Naomi K.", "Anonymous", "Hannah W.", "Caleb O."]


def cmd_load_test(n=100):
    """Adds n varied sample testimonies at once, flagged as simulated so they can be removed in one tap."""
    pool = []
    with conn(True) as c:
        s = get_settings(c)
        cats = list(get_cats()) or ["healing"]
        for _ in range(n):
            if not pool:
                pool = random.sample(SAMPLES, len(SAMPLES))          # use every sample before repeating one
            cat, text = pool.pop()
            cat = cat if cat in cats else random.choice(cats)
            cur = c.execute(
                "INSERT INTO t(name,text,cat,status,sort_key,words,pages,created,test) VALUES(?,?,?,?,0,?,?,?,1)",
                (random.choice(NAMES), text, cat, "queued" if s["auto"] else "pending",
                 words(text), json.dumps(paginate(text)), time.time()))
            c.execute("UPDATE t SET sort_key=id WHERE id=?", (cur.lastrowid,))


def cmd_clear_test():
    with conn(True) as c:
        e = load_engine(c)
        if e["live_id"]:
            r = c.execute("SELECT test FROM t WHERE id=?", (e["live_id"],)).fetchone()
            if r and r["test"]:
                e.update(phase="idle", live_id=None, page_idx=0)
                save_engine(c, e)
        c.execute("DELETE FROM t WHERE test=1")


# --------------------------------------------------------------------------- #
# The engine: decides what is on screen. Only the screen page advances it.
# --------------------------------------------------------------------------- #
def assign_scene(c, e, t):
    sc = t.get("scene")
    if not sc:
        base = POOLS.get(t["cat"]) or list(SCENES)
        pool = [k for k in base if k != e["scene"]] or list(base)
        sc = random.choice(pool)
        c.execute("UPDATE t SET scene=? WHERE id=?", (sc, t["id"]))
        t["scene"] = sc
    if sc != e["scene"]:
        e["prev_scene"], e["scene"] = e["scene"], sc


def finish_live(c, e, live, s, at):
    if live:
        c.execute("UPDATE t SET status='done' WHERE id=? AND status='live'", (live["id"],))
        e["last_name"] = live["name"]
    e.update(phase="gap", live_id=None, t0=at, gap_dur=s["gap_eff"], page_idx=0)   # no pause at all when the thank-you is off
    nxt = first_queued(c)
    if nxt:                       # change the backdrop during the pause
        assign_scene(c, e, nxt)


def step(c, e, s, now):
    """Advance the engine by one move. Returns True if something changed."""
    if e["phase"] == "show":
        live = get_t(c, e["live_id"]) if e["live_id"] else None
        if not live:
            e["phase"] = "idle"
            return True
        pages = json.loads(live["pages"])
        if now - e["t0"] >= e["dur"]:
            if e["page_idx"] < len(pages) - 1:
                e["t0"] += e["dur"]
                e["page_idx"] += 1
                e["dur"] = page_secs(pages[e["page_idx"]], s["pace"])
            else:
                finish_live(c, e, live, s, e["t0"] + e["dur"])
            return True
    elif e["phase"] == "gap":
        if now - e["t0"] >= e["gap_dur"]:
            e["phase"] = "idle"
            return True
    if e["phase"] == "idle":
        nxt = first_queued(c)
        if nxt:
            took = c.execute("UPDATE t SET status='live' WHERE id=? AND status='queued'", (nxt["id"],))
            if took.rowcount != 1:                     # already taken: never show the same testimony twice
                return True
            assign_scene(c, e, nxt)
            pages = json.loads(nxt["pages"])
            e.update(phase="show", live_id=nxt["id"], page_idx=0, t0=now, dur=page_secs(pages[0], s["pace"]))
            return True
    return False


def snapshot(c, e, s, now):
    live, pages = None, []
    if e["live_id"]:
        live = get_t(c, e["live_id"])
        if live:
            pages = json.loads(live["pages"])
    counts = {r["cat"]: r["n"] for r in c.execute(
        "SELECT cat, COUNT(*) n FROM t WHERE status IN ('queued','live','done') GROUP BY cat")}
    return {**e, "live": live, "pages": pages, "pace": s["pace"], "gap": s["gap"],
            "running": s["running"], "auto": s["auto"], "now": now, "counts": counts,
            "header": s["header"], "show_qr": s["show_qr"], "show_thanks": s["show_thanks"], "logo_v": s["logo_v"],
            "show_meter": s["show_meter"], "reactions": s["reactions"], "screen_theme": s["screen_theme"],
            "guide_on": s["guide_until"] > now, "guide_idle": s["guide_idle"], "guide_url": s["guide_url"]}


def tick():
    """Called by the screen page every half second."""
    with conn(True, timeout=2) as c:        # never wait long: the screen has to keep moving
        now = time.time()                   # read once the lock is ours, so waiting for it can never shorten a testimony
        s, e = get_settings(c), load_engine(c)
        guide_on = s["guide_until"] > now
        if s["running"]:
            away = now - (e["last_seen"] or now)
            if (away > 3 or guide_on) and e["phase"] in ("show", "gap"):
                e["t0"] += away          # screen was closed, or the how-to guide is up: hold the clock
            if not guide_on:
                for _ in range(8):
                    if not step(c, e, s, now):
                        break
        e["last_seen"] = now
        if random.random() < 0.01:        # tidy old reactions now and then
            c.execute("DELETE FROM reactions WHERE ts < ?", (now - 3600,))
        save_engine(c, e)
        return snapshot(c, e, s, now)


def safe_tick():
    """tick(), but if the database is busy (for example in the middle of a huge burst) keep showing the current state."""
    try:
        return tick()
    except sqlite3.OperationalError:
        try:
            return peek()
        except Exception:
            return None


def peek():
    now = time.time()
    with conn() as c:
        return snapshot(c, load_engine(c), get_settings(c), now)


def stats():
    with conn() as c:
        s = get_settings(c)
        counts = {r["status"]: r["n"] for r in c.execute("SELECT status, COUNT(*) n FROM t GROUP BY status")}
        e = load_engine(c)
        nq, wq, pq = c.execute(QUEUE_SUMS).fetchone()
        eta = eta_secs(nq, wq, pq, s["pace"], s["gap_eff"])
        if e["phase"] == "show" and e["live_id"]:
            live = get_t(c, e["live_id"])
            eta += max(0, read_secs(json.loads(live["pages"]), s["pace"]) - elapsed_in(e, live, s, time.time()))
    with conn() as c:
        simulated = c.execute("SELECT COUNT(*) FROM t WHERE test=1").fetchone()[0]
    return {"received": sum(counts.values()), "queued": counts.get("queued", 0), "pending": counts.get("pending", 0),
            "shown": counts.get("done", 0), "eta": eta, "test": simulated}


# --------------------------------------------------------------------------- #
# Reactions and the how-to guide
# --------------------------------------------------------------------------- #
def send_reaction(kind):
    """Returns 'ok', 'off' (switched off by the operator) or 'busy' (too many at once)."""
    if kind not in REACTIONS:
        return "bad"
    now = time.time()
    with conn(True) as c:
        if not get_settings(c)["reactions"]:
            return "off"
        if c.execute("SELECT COUNT(*) FROM reactions WHERE ts > ?", (now - 1,)).fetchone()[0] >= 80:
            return "busy"
        c.execute("INSERT INTO reactions(kind, ts) VALUES(?,?)", (kind, now))
    return "ok"


def reactions_enabled():
    with conn() as c:
        return get_settings(c)["reactions"]


def max_reaction_id():
    with conn() as c:
        return c.execute("SELECT COALESCE(MAX(id),0) FROM reactions").fetchone()[0]


def new_reactions(after_id):
    with conn() as c:
        return [dict(r) for r in c.execute("SELECT id, kind, COALESCE(n, 1) AS n FROM reactions WHERE id > ? ORDER BY id LIMIT 300", (after_id,))]


def cmd_guide(on):
    with conn(True) as c:
        put_setting(c, "guide_until", 9e12 if on else 0)


def cmd_guide_url():
    url = st.session_state["set_guide_url"].strip()
    if not re.match(r"^https?://[^\s\"'<>]+$", url):
        url = ""
    with conn(True) as c:
        put_setting(c, "guide_url", url)


# --------------------------------------------------------------------------- #
# Admin tools: logo, delete password, backup, export, delete
# --------------------------------------------------------------------------- #
def sniff_image(b):
    if b[:8] == b"\x89PNG\r\n\x1a\n":
        return "image/png"
    if b[:3] == b"\xff\xd8\xff":
        return "image/jpeg"
    if b[:4] == b"RIFF" and b[8:12] == b"WEBP":
        return "image/webp"
    head = b[:2000].lstrip().lower()
    if (head.startswith(b"<svg") or head.startswith(b"<?xml")) and b"<svg" in head:
        return "image/svg+xml"
    return None


def save_logo(data):
    mime = sniff_image(data)
    if not mime:
        return "Please choose a PNG, JPG, WebP or SVG image."
    if len(data) > MAX_LOGO:
        return "That image is over 600 KB. Please choose a smaller one."
    with conn(True) as c:
        c.execute("INSERT INTO assets(k,mime,data) VALUES('logo',?,?) "
                  "ON CONFLICT(k) DO UPDATE SET mime=excluded.mime, data=excluded.data", (mime, data))
        put_setting(c, "logo_v", time.time())
    return None


def clear_logo():
    with conn(True) as c:
        c.execute("DELETE FROM assets WHERE k='logo'")
        put_setting(c, "logo_v", "0")


@st.cache_data(show_spinner=False)
def logo_uri(version):
    if version in ("0", ""):
        return ""
    with conn() as c:
        r = c.execute("SELECT mime,data FROM assets WHERE k='logo'").fetchone()
    if not r:
        return ""
    ext = {"image/png": "png", "image/jpeg": "jpg", "image/webp": "webp", "image/svg+xml": "svg"}.get(r["mime"], "img")
    url = static_file(f"logo/{hashlib.sha1(r['data']).hexdigest()[:16]}.{ext}", r["data"])
    return url or f"data:{r['mime']};base64,{base64.b64encode(r['data']).decode()}"


def _hash_pw(pw, salt):
    return hashlib.pbkdf2_hmac("sha256", pw.encode(), salt, 200_000).hex()


def has_delete_pw():
    with conn() as c:
        return c.execute("SELECT 1 FROM settings WHERE k='del_pw'").fetchone() is not None


def set_delete_pw(pw):
    salt = secrets.token_bytes(16)
    with conn(True) as c:
        put_setting(c, "del_pw", f"{salt.hex()}${_hash_pw(pw, salt)}")


def check_delete_pw(pw):
    with conn() as c:
        r = c.execute("SELECT v FROM settings WHERE k='del_pw'").fetchone()
    if not r:
        return False
    salt_hex, digest = r["v"].split("$")
    return hmac.compare_digest(_hash_pw(pw, bytes.fromhex(salt_hex)), digest)


def backup_db():
    os.makedirs(BACKUP_DIR, exist_ok=True)
    path = os.path.join(BACKUP_DIR, time.strftime("testimonies-%Y%m%d-%H%M%S.db"))
    src, dst = sqlite3.connect(DB_PATH), sqlite3.connect(path)
    src.backup(dst)
    dst.close()
    src.close()
    return path


def delete_data(scope):
    """Always saves a backup copy first. scope: 'done' (already shown) or 'all'."""
    backup = backup_db()
    with conn(True) as c:
        if scope == "all":
            c.execute("DELETE FROM t")
            e = load_engine(c)
            e.update(phase="idle", live_id=None, page_idx=0, t0=0, dur=0, last_name="")
            save_engine(c, e)
        else:
            c.execute("DELETE FROM t WHERE status IN ('done','rejected')")
    return backup


def _safe_cell(v):
    v = str(v)
    return "'" + v if v[:1] in ("=", "+", "-", "@") else v


def export_csv():
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(["id", "received", "name", "category", "status", "words", "testimony"])
    with conn() as c:
        for r in c.execute("SELECT * FROM t ORDER BY id"):
            w.writerow([r["id"], time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(r["created"] or 0)),
                        _safe_cell(r["name"]), r["cat"], r["status"], r["words"], _safe_cell(r["text"])])
    return buf.getvalue()


# --------------------------------------------------------------------------- #
# Backdrops: eleven scenes drawn with SVG and CSS (no image files needed)
# --------------------------------------------------------------------------- #
SVG_CSS = """.tw{animation:tw 4s ease-in-out infinite}@keyframes tw{0%,100%{opacity:.25}50%{opacity:1}}
.rise{animation:sunrise 40s ease-out forwards}@keyframes sunrise{from{transform:translateY(90px)}to{transform:none}}
.wv1{animation:wv 22s linear infinite}.wv2{animation:wv 14s linear infinite}.wv3{animation:wv 9s linear infinite}
@keyframes wv{to{transform:translateX(-1600px)}}
.shim{transform-box:fill-box;transform-origin:center;animation:shim 3s ease-in-out infinite}
@keyframes shim{0%,100%{transform:scaleX(.8);opacity:.5}50%{transform:scaleX(1.1);opacity:.9}}
.drift{animation:drift 60s ease-in-out infinite alternate}@keyframes drift{from{transform:translateX(-260px)}to{transform:translateX(260px)}}
.sway{transform-box:fill-box;transform-origin:50% 100%;animation:sway 5s ease-in-out infinite alternate}
.sway.b{animation-duration:7s;animation-delay:-2s}@keyframes sway{from{transform:skewX(-3deg)}to{transform:skewX(3deg)}}"""


STATIC_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "static")


def static_file(rel, data):
    """Saves a file under static/ (once) and returns its web address, or '' if that folder cannot be written."""
    try:
        path = os.path.join(STATIC_DIR, rel)
        if not os.path.exists(path):
            os.makedirs(os.path.dirname(path), exist_ok=True)
            tmp = path + ".tmp"
            with open(tmp, "wb") as f:
                f.write(data)
            os.replace(tmp, path)
        return "/app/static/" + rel.replace(os.sep, "/")
    except OSError:
        return ""


def svg_img(svg, cls="", alt=""):
    """Streamlit's HTML cleaner removes inline <svg>, but keeps images, so pictures are sent as embedded images."""
    uri = "data:image/svg+xml;base64," + base64.b64encode(svg.encode("utf-8")).decode()
    return f'<img class="{cls}" src="{uri}" alt="{alt}">'


def _svg(inner):
    svg = ('<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 1600 900" preserveAspectRatio="xMidYMid slice">'
           f'<style>{SVG_CSS}</style>{inner}</svg>')
    url = static_file(f"art/{hashlib.sha1(svg.encode()).hexdigest()[:16]}.svg", svg.encode())   # a small file, kept by the browser
    return f'<img class="svgi" src="{url}" alt="">' if url else svg_img(svg, "svgi")


def _stars(r, n, maxy):
    return "".join(
        f'<circle cx="{r.random() * 1600:.0f}" cy="{r.random() * maxy:.0f}" r="{r.random() * 1.6 + .4:.1f}" fill="#fff" '
        f'class="tw" style="animation-duration:{r.random() * 4 + 2:.1f}s;animation-delay:-{r.random() * 5:.1f}s"/>'
        for _ in range(n))


def _ridge(y, amp, f, ph, fill, peaky=False):
    d = f"M0 900L0 {y}"
    for x in range(0, 1601, 16):
        v = math.sin(x * f + ph) * amp + math.sin(x * f * 2.3 + ph * 1.7) * amp * .45
        if peaky:
            v = -abs(v) * 1.25
        d += f"L{x} {y + v:.1f}"
    return f'<path d="{d}L1600 900Z" fill="{fill}"/>'


def _wave(y, amp, fill, cls):
    d = f"M0 900L0 {y}"
    for x in range(0, 3201, 20):
        d += f"L{x} {y + math.sin(x * math.pi * 2 / 800) * amp:.1f}"
    return f'<path class="{cls}" d="{d}L3200 900Z" fill="{fill}"/>'


def _glow(pre, cx, cy, rad, col, op):
    g = f"{pre}{cx}{cy}"
    return (f'<defs><radialGradient id="{g}"><stop offset="0" stop-color="{col}" stop-opacity="{op}"/>'
            f'<stop offset="1" stop-color="{col}" stop-opacity="0"/></radialGradient></defs>'
            f'<circle cx="{cx}" cy="{cy}" r="{rad}" fill="url(#{g})"/>')


def _acacia(tx, ty, s):
    return (f'<g transform="translate({tx} {ty}) scale({s})" fill="#120a18">'
            '<path d="M70 160C80 100 100 70 118 20L132 20C118 80 120 110 140 160Z"/>'
            '<path d="M118 70C80 50 40 46 10 30L14 24C50 38 90 40 126 56Z"/>'
            '<path d="M128 60C170 48 220 44 260 22L256 16C214 34 170 36 124 48Z"/>'
            '<ellipse cx="130" cy="14" rx="150" ry="22"/><ellipse cx="20" cy="30" rx="90" ry="17"/>'
            '<ellipse cx="250" cy="28" rx="100" ry="17"/></g>')


def _beams(items, extra=""):
    return "".join(
        f'<div class="beam" style="left:{l}%;width:{w}vw;transform:rotate({a}deg);animation-delay:-{i * 1.3:.1f}s;{extra}"></div>'
        for i, (l, a, w) in enumerate(items))


def sc_sunrise(r):
    return ("linear-gradient(180deg,#160f3a 0%,#5b2a73 28%,#c2506b 52%,#f59a55 72%,#ffd58a 88%)",
            _svg(_glow("sr", 800, 640, 520, "#ffe3a8", .65) + '<g class="rise"><circle cx="800" cy="640" r="96" fill="#fff4cf"/></g>'
                 + _ridge(660, 26, .006, 1, "rgba(190,70,110,.75)") + _ridge(720, 30, .005, 3, "#6a2b66")
                 + _ridge(780, 22, .008, 5, "#2a1448") + _ridge(850, 16, .01, 2, "#130a2a")
                 + '<path d="M300 220q14-12 28 0q14-12 28 0M380 160q10-9 20 0q10-9 20 0M1120 260q12-10 24 0q12-10 24 0" '
                   'stroke="#2a1448" stroke-width="3" fill="none" opacity=".6"/>'))


def sc_night(r):
    return ("linear-gradient(180deg,#03030f 0%,#0b0b2e 55%,#1d1a55 100%)",
            _svg(_stars(r, 170, 620) + _glow("nm", 1190, 200, 200, "#cfd6ff", .5)
                 + '<circle cx="1190" cy="200" r="62" fill="#f6f1dd"/><circle cx="1170" cy="185" r="10" fill="#d9d2b8" opacity=".6"/>'
                   '<circle cx="1210" cy="220" r="14" fill="#d9d2b8" opacity=".5"/>'
                 + _ridge(760, 28, .006, 2, "#0c0a2a") + _ridge(830, 20, .009, 4, "#07061a")))


def sc_ocean(r):
    shimmer = "".join(
        f'<ellipse class="shim" style="animation-delay:-{i * .4:.1f}s" cx="800" cy="{590 + i * 26}" rx="{110 - i * 10}" ry="4" fill="#ffd79a"/>'
        for i in range(7))
    return ("linear-gradient(180deg,#201046 0%,#7b2f7e 30%,#e8667a 50%,#ffb36b 62%)",
            _svg(_glow("oc", 800, 570, 460, "#ffd79a", .6) + '<circle cx="800" cy="570" r="112" fill="#ffe6a8"/>'
                 '<defs><linearGradient id="oc-sea" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stop-color="#8a3d7e"/>'
                 '<stop offset="1" stop-color="#150f4a"/></linearGradient></defs><rect y="570" width="1600" height="330" fill="url(#oc-sea)"/>'
                 + shimmer + _wave(640, 10, "rgba(40,20,90,.35)", "wv1") + _wave(720, 16, "rgba(25,14,80,.5)", "wv2")
                 + _wave(800, 22, "rgba(12,8,50,.7)", "wv3")))


def sc_stained(r):
    return ("radial-gradient(circle at 50% 50%,#1a1030 0%,#07050f 75%)",
            '<div class="rw"><i style="background:repeating-conic-gradient(#7c3aed 0 10deg,#db2777 10deg 20deg,#f59e0b 20deg 30deg,'
            '#10b981 30deg 40deg,#0ea5e9 40deg 50deg,#a855f7 50deg 60deg);opacity:.85"></i>'
            '<i style="background:repeating-radial-gradient(circle,rgba(6,4,16,.92) 0 5px,transparent 5px calc(150vmin/14))"></i>'
            '<i style="background:repeating-conic-gradient(rgba(6,4,16,.92) 0 .5deg,transparent .5deg 10deg)"></i>'
            '<i style="background:radial-gradient(circle,rgba(6,4,16,.95) 0 6%,transparent 7%)"></i>'
            '<i style="background:radial-gradient(circle,transparent 0 38%,rgba(5,4,14,.96) 68%)"></i></div>')


def sc_savanna(r):
    return ("linear-gradient(180deg,#1c1240 0%,#6b2a5e 22%,#c9483f 45%,#f4893a 62%,#ffd27a 76%)",
            _svg(_glow("sv", 1060, 600, 520, "#ffd8a0", .6) + '<circle cx="1060" cy="610" r="118" fill="#fff0b8"/>'
                 + _ridge(700, 18, .006, 1, "#3a1830") + '<rect y="740" width="1600" height="160" fill="#1b0f1e"/>'
                 + _acacia(330, 590, 1.25) + _acacia(1180, 660, .55)
                 + '<path d="M600 250q14-11 28 0q14-11 28 0M680 200q10-8 20 0q10-8 20 0M740 270q9-7 18 0q9-7 18 0" '
                   'stroke="#1b0f1e" stroke-width="3" fill="none" opacity=".7"/>'))


def sc_aurora(r):
    return ("linear-gradient(180deg,#02040f 0%,#061a2c 60%,#0a2a3a 100%)",
            '<div class="blob" style="left:5%;top:10%;width:60vw;height:36vh;background:radial-gradient(ellipse,rgba(52,211,153,.75),transparent 70%)"></div>'
            '<div class="blob" style="left:35%;top:4%;width:55vw;height:30vh;background:radial-gradient(ellipse,rgba(139,92,246,.7),transparent 70%);animation-delay:-8s"></div>'
            '<div class="blob" style="left:-5%;top:28%;width:50vw;height:26vh;background:radial-gradient(ellipse,rgba(34,211,238,.55),transparent 70%);animation-delay:-14s"></div>'
            + _svg(_stars(r, 150, 520) + _ridge(700, 70, .007, 2, "#03101c", True) + _ridge(800, 60, .01, 5, "#020812", True)))


def sc_mist(r):
    return ("linear-gradient(180deg,#27406f 0%,#6f83b4 35%,#e4a7b0 62%,#ffd9b0 80%)",
            _svg(_glow("ms", 1100, 470, 420, "#fff0cf", .55) + _ridge(540, 70, .006, 1, "rgba(70,80,135,.6)", True)
                 + _ridge(620, 70, .008, 3, "rgba(48,56,108,.75)", True) + _ridge(700, 60, .009, 5, "rgba(30,36,86,.88)", True)
                 + _ridge(800, 44, .012, 7, "#14163a", True))
            + '<div class="fog" style="top:50%"></div><div class="fog" style="top:64%;animation-delay:-14s;opacity:.7"></div>'
              '<div class="fog" style="top:78%;animation-delay:-26s;opacity:.55"></div>')


def sc_beams(r):
    return ("radial-gradient(ellipse at 50% 0%,#6a431a 0%,#21143d 45%,#07050f 100%)",
            _beams([(8, -22, 9), (22, -12, 12), (36, -5, 15), (48, 0, 9), (60, 6, 12), (73, 13, 15), (86, 22, 9)])
            + _svg('<path d="M520 900V430Q520 150 800 60Q1080 150 1080 430V900" fill="none" stroke="rgba(255,222,150,.35)" stroke-width="3"/>'
                   '<path d="M580 900V440Q580 200 800 120Q1020 200 1020 440V900" fill="none" stroke="rgba(255,222,150,.2)" stroke-width="2"/>'
                   + _glow("bm", 800, 120, 300, "#ffe2a0", .5)))


def sc_clouds(r):
    def cloud(x, y, s, o, d):
        return (f'<g class="drift" style="animation-duration:{d}s"><g transform="translate({x} {y}) scale({s})" fill="#fff" opacity="{o}">'
                '<circle cx="0" cy="0" r="80"/><circle cx="90" cy="-24" r="100"/><circle cx="190" cy="0" r="84"/><circle cx="260" cy="14" r="60"/></g></g>')
    body = (cloud(120, 260, 1.3, .9, 70) + cloud(900, 180, 1.6, .85, 90) + cloud(1250, 420, 1.1, .8, 60)
            + cloud(400, 560, 1.5, .9, 80) + cloud(1000, 700, 1.8, .95, 100) + cloud(-100, 760, 1.4, .9, 65))
    return ("linear-gradient(180deg,#1b3f8f 0%,#4f8de0 38%,#a9ccf5 62%,#ffe2b4 90%)",
            '<div style="position:absolute;inset:0;background:radial-gradient(circle at 50% 12%,rgba(255,240,190,.85),transparent 48%)"></div>'
            + _svg('<defs><filter id="cl-f"><feGaussianBlur stdDeviation="16"/></filter></defs><g filter="url(#cl-f)">' + body + '</g>'))


def sc_meadow(r):
    a, b = "", ""
    for i in range(150):
        x, y, h = r.random() * 1600, 780 + r.random() * 120, 40 + r.random() * 80
        col = r.choice(["#d6b24a", "#b99a35", "#8e9b3a", "#e8c86a"])
        d = (f'<path d="M{x:.0f} {y:.0f}q{r.random() * 8 - 4:.0f} -{h / 2:.0f} {r.random() * 16 - 8:.0f} -{h:.0f}" '
             f'stroke="{col}" stroke-width="3" fill="none" stroke-linecap="round"/>')
        if i % 2:
            b += d
        else:
            a += d
    return ("linear-gradient(180deg,#3b5aa8 0%,#f0a46b 40%,#ffe0a0 62%)",
            _svg(_glow("md", 1200, 560, 480, "#fff2c0", .7) + '<circle cx="1200" cy="560" r="78" fill="#fffbe2"/>'
                 + _ridge(620, 24, .006, 1, "#7f8f3e") + _ridge(690, 26, .007, 3, "#98973a") + _ridge(760, 20, .009, 5, "#a78a2a")
                 + '<rect y="800" width="1600" height="100" fill="#6e5a1c"/>'
                 + f'<g class="sway">{a}</g><g class="sway b">{b}</g>'))


def sc_forest(r):
    trunks = "".join(f'<rect x="{r.random() * 1600:.0f}" y="0" width="{18 + r.random() * 50:.0f}" height="900" fill="rgba(4,18,9,{.55 + r.random() * .4:.2f})"/>'
                     for _ in range(16))
    rays = _beams([(10, -14, 8), (30, -8, 10), (52, -2, 12), (72, 6, 14)],
                  "background:linear-gradient(180deg,rgba(210,255,170,.5),rgba(210,255,170,0) 75%);")
    return ("linear-gradient(180deg,#07210f 0%,#0f3a1c 50%,#0a2a14 100%)",
            rays + _svg(trunks + _ridge(840, 14, .01, 2, "#04140a") + '<ellipse cx="800" cy="-20" rx="900" ry="120" fill="#04140a"/>'))


SCENES = {"sunrise": sc_sunrise, "night": sc_night, "ocean": sc_ocean, "stained": sc_stained, "savanna": sc_savanna,
          "aurora": sc_aurora, "mist": sc_mist, "beams": sc_beams, "clouds": sc_clouds, "meadow": sc_meadow, "forest": sc_forest}


@lru_cache(maxsize=None)
def scene_markup(name):
    bg, inner = SCENES[name](random.Random(name))
    return f'<div class="scene" style="background:{bg}">{inner}</div>'


@lru_cache(maxsize=1)
def motes_markup():
    r = random.Random(7)
    return "".join(
        f'<i class="mote" style="left:{r.random() * 100:.1f}%;width:{r.random() * 4 + 2:.1f}px;height:{r.random() * 4 + 2:.1f}px;'
        f'animation-duration:{r.random() * 18 + 14:.1f}s;animation-delay:-{r.random() * 30:.1f}s"></i>' for _ in range(34))


QR_ERROR = ""


@lru_cache(maxsize=4)
def qr_svg(url):
    """The QR code as an embedded image, or '' if it cannot be drawn (the reason is kept in QR_ERROR)."""
    global QR_ERROR
    try:
        import segno
        svg = segno.make(url, error="m").svg_inline(scale=1, border=1, dark="#181A2B", light="#FFFFFF")
        m = re.match(r"<svg\b([^>]*)>", svg)
        w = re.search(r'\bwidth="(\d+)"', m.group(1))
        h = re.search(r'\bheight="(\d+)"', m.group(1))
        svg = (f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w.group(1)} {h.group(1)}" '
               f'shape-rendering="crispEdges">' + svg[m.end():])
        url = static_file(f"qr/{hashlib.sha1(svg.encode()).hexdigest()[:16]}.svg", svg.encode())
        if url:
            return f'<img class="qrimg" src="{url}" alt="QR code: scan to share a testimony">'
        return svg_img(svg, "qrimg", "QR code: scan to share a testimony")
    except Exception as ex:                      # never leave the page blank: callers show the web address instead
        QR_ERROR = f"{type(ex).__name__}: {ex}"
        return ""


def qr_or_link(url, cls=""):
    qr = qr_svg(url)
    if qr:
        return qr
    shown = re.sub(r"^https?://", "", url)
    return f'<span class="qrtext {cls}">{_html.escape(shown)}</span>'


def bg_html(scene, prev, light=False):
    under = f'<div class="bgL">{scene_markup(prev)}</div>' if prev and prev != scene and prev in SCENES else ""
    return (f'{under}<div class="bgL fade">{scene_markup(scene)}</div>'
            f'<div class="scrim{" light" if light else ""}"></div>')


def meter_html(counts):
    total = sum(counts.values())
    if not total:
        return ""
    allc = get_cats(False)
    order = {k: i for i, k in enumerate(allc)}
    ranked = sorted((k for k, n in counts.items() if n > 0), key=lambda k: (-counts[k], order.get(k, 99)))[:5]
    top = counts[ranked[0]]
    cells = "".join(
        f'<div class="mc"><span class="mr" style="--c:{cat_info(k, allc)[1]}">{i + 1}</span>'
        f'<span class="ml">{_html.escape(cat_info(k, allc)[0])}</span><b>{counts[k]}</b>'
        f'<i style="--w:{counts[k] / top * 100:.0f}%;--c:{cat_info(k, allc)[1]}"></i></div>' for i, k in enumerate(ranked))
    return f'<div class="meter"><span class="mt">{total} shared tonight</span><div class="mrow">{cells}</div></div>'


def guide_html(qr, media_url=""):
    host = re.sub(r"^https?://", "", PUBLIC_URL)
    if media_url:
        tag = (f'<video class="gmedia" src="{_html.escape(media_url, quote=True)}" autoplay muted loop playsinline></video>'
               if re.search(r"\.(mp4|webm|mov)(\?|$)", media_url, re.I)
               else f'<img class="gmedia" src="{_html.escape(media_url, quote=True)}" alt="">')
        return f'<div class="guide"><h2 class="gt">How to share your testimony</h2>{tag}</div>'
    steps = [("Scan the code", "Point your phone camera at the QR code."),
             ("Open the link", "Tap the link that appears on your phone."),
             ("Type your testimony", "Write it in your own words, as long as you like."),
             ("Tap send", "Your testimony joins the line and appears on this screen.")]
    lis = "".join(f'<li class="gl{i + 1}"><b>{i + 1}</b><div><h3>{t}</h3><p>{d}</p></div></li>' for i, (t, d) in enumerate(steps))
    form = ('<div class="gform"><h4>What has God done for you?</h4><div class="gta">'
            '<span style="--w:100%"></span><span style="--w:92%"></span><span style="--w:58%"></span></div>'
            '<div class="gsend">Send my testimony</div>')
    return ('<div class="guide"><h2 class="gt">How to share your testimony</h2><div class="gbody"><div class="gph">'
            f'<div class="gs gs1"><div class="gfr"><div class="gq">{qr}</div><i class="gbr a"></i><i class="gbr b"></i><i class="gbr c"></i><i class="gbr d"></i><span class="gscan"></span></div></div>'
            f'<div class="gs gs2"><div class="glink"><small>Open link</small><b>{_html.escape(host)}</b></div><span class="gtap"></span></div>'
            f'<div class="gs gs3">{form}</div></div>'
            f'<div class="gs gs4">{form}<div class="gok"><i>✓</i>Thank you for sharing</div></div></div></div>'
            f'<ol class="gsteps">{lis}</ol></div></div>')


def stage_html(sn):
    ph, inner = sn["phase"], ""
    qr = qr_or_link(f"{PUBLIC_URL}/?view=submit")
    if ph == "show" and sn["live"]:
        live, pages, i = sn["live"], sn["pages"], sn["page_idx"]
        n, page = len(pages), sn["pages"][sn["page_idx"]]
        text = ("“" if i == 0 else "") + _html.escape(page) + ("”" if i == n - 1 else "")
        inner = (f'<div class="pgwrap {"pa" if sn.get("seq", i) % 2 == 0 else "pb"}">'
                 f'<p class="s-text" style="font-size:calc(var(--u)*{font_k(words(page))})">{text}</p>'
                 f'<div class="s-name">– {_html.escape(live["name"])}</div></div>')
    elif ph == "gap":
        if sn["show_thanks"]:
            who = sn["last_name"]
            who = "friend" if not who or who == "Anonymous" else who.split()[0]
            gap = max(sn["gap_dur"], 0.5)
            dots = "".join(f'<i style="animation-delay:{gap * j / 4:.2f}s"></i>' for j in range(4))
            inner = f'<div class="gapwrap"><p class="gapH">Thank you, {_html.escape(who)}.</p><div class="dots">{dots}</div></div>'
    else:
        big = f'<div class="idleQ">{qr}</div>' if sn["show_qr"] else ""
        inner = ('<div class="gapwrap"><h2 class="idleH">Share what God has done</h2>'
                 f'<p class="idleP">Scan the code and send your testimony</p>{big}</div>')

    logo = logo_uri(sn["logo_v"])
    head = (f'<img src="{logo}" alt="">' if logo else "") + \
           (f'<h1>{_html.escape(sn["header"])}</h1>' if sn["header"] else "")
    header = f'<header class="hdr">{head}</header>' if head else ""
    corner = (f'<div class="qrc">{qr}<small>Scan to share</small></div>'
              if sn["show_qr"] and ph in ("show", "gap") else "")
    guide = guide_html(qr, sn["guide_url"]) if (sn["guide_on"] or (ph == "idle" and sn["guide_idle"])) else ""
    light = " light" if sn["screen_theme"] == "light" else ""
    return f'<div class="stage{light}"><div class="layer">{inner}</div>{header}{corner}{guide}</div>'


def meter_layer(sn, counts):
    """The ranking meter, in its own layer so that its changing numbers never redraw the testimony."""
    if not sn["show_meter"] or sn["guide_on"] or (sn["phase"] == "idle" and sn["guide_idle"]):
        return ""
    m = meter_html(counts)
    if not m:
        return ""
    return f'<div class="stage mlayer{" light" if sn["screen_theme"] == "light" else ""}">{m}</div>'


def meter_counts(sn):
    ss = st.session_state
    shown = ss.get("meter_shown")
    if shown is None or sn["now"] - ss.get("meter_at", 0) >= 4 or sum(sn["counts"].values()) < sum(shown.values()):
        ss["meter_shown"] = shown = dict(sn["counts"])
        ss["meter_at"] = sn["now"]
    return shown


def fx_html(sn):
    """Floating reactions. Each one keeps its place in the animation even when the markup is refreshed."""
    ss = st.session_state
    if "rx_last" not in ss:
        ss["rx_last"], ss["rx_live"] = max_reaction_id(), []
    now = sn["now"]
    if sn["reactions"]:
        fresh = new_reactions(ss["rx_last"])
        if fresh:
            ss["rx_last"] = fresh[-1]["id"]
        taps = [(r["id"] * 10 + i, r["kind"]) for r in fresh for i in range(min(r["n"], 3))]
        for rid, kind in (taps if len(taps) <= 3 else random.sample(taps, 3)):     # never draw a flood
            ss["rx_live"].append((rid, kind, now))
    else:
        ss["rx_last"], ss["rx_live"] = max_reaction_id(), []
    ss["rx_live"] = [x for x in ss["rx_live"] if now - x[2] < 4.4][-24:]
    out = []
    for rid, kind, born in ss["rx_live"]:
        r = random.Random(rid)
        out.append(f'<span class="fl" style="left:calc(var(--u)*{86 + r.random() * 10:.1f});font-size:calc(var(--u)*{4 + r.random() * 2.5:.1f});'
                   f'--dx:calc(var(--u)*{(r.random() - .5) * 8:.1f});animation-delay:-{now - born:.2f}s">{REACTIONS[kind]}</span>')
    return f'<div class="fxl">{"".join(out)}</div>'


# --------------------------------------------------------------------------- #
# Styles
# --------------------------------------------------------------------------- #
FONTS = "@import url('https://fonts.googleapis.com/css2?family=Fredoka:wght@400;500;600;700&family=Nunito+Sans:wght@400;600;700;800&display=swap');"

CSS_CHROME = FONTS + """
header[data-testid="stHeader"],[data-testid="stToolbar"],[data-testid="stDecoration"],[data-testid="stStatusWidget"],
[data-testid="stSidebar"],[data-testid="stSidebarCollapsedControl"],[data-testid="collapsedControl"],footer,#MainMenu{display:none!important}
[data-stale="true"]{opacity:1!important}
:root{--head:'Fredoka','Trebuchet MS','DejaVu Sans',system-ui,sans-serif;--body:'Nunito Sans','Segoe UI',system-ui,-apple-system,sans-serif;
 --ink:#181A2B;--cream:#F5EFE3;--card:#FFFDF8;--navy2:#262A45;--yellow:#FFC93C;--orange:#FF7A1A;--mint:#7ADFB0;--peri:#9DB4FF;--blue:#2F4BDB;--lilac:#B7B3C9}
.stApp{background:#181A2B;font-family:var(--body)}
"""

CSS_SCREEN = """
html,body,.stApp,[data-testid="stAppViewContainer"],[data-testid="stMain"],section.main{overflow:hidden!important;height:100vh!important;cursor:none}
.block-container,[data-testid="stMainBlockContainer"]{padding:0!important;max-width:100%!important}
[data-testid="stVerticalBlock"]{gap:0!important}
[data-testid="stElementContainer"]{height:0!important;min-height:0!important;margin:0!important}
.bgL{position:fixed;inset:0;overflow:hidden;z-index:1000}
.bgL.fade{animation:fadein 1.4s both}
.scene{position:absolute;inset:-4%;animation:kb 50s ease-in-out infinite alternate}
.scene img.svgi{position:absolute;inset:0;width:100%;height:100%;object-fit:cover;display:block}
@keyframes kb{from{transform:scale(1)}to{transform:scale(1.1) translate(-1%,-1%)}}
@keyframes fadein{from{opacity:0}to{opacity:1}}
.tw{animation:tw 4s ease-in-out infinite}@keyframes tw{0%,100%{opacity:.25}50%{opacity:1}}
.rise{animation:sunrise 40s ease-out forwards}@keyframes sunrise{from{transform:translateY(90px)}to{transform:none}}
.wv1{animation:wv 22s linear infinite}.wv2{animation:wv 14s linear infinite}.wv3{animation:wv 9s linear infinite}
@keyframes wv{to{transform:translateX(-1600px)}}
.shim{transform-box:fill-box;transform-origin:center;animation:shim 3s ease-in-out infinite}
@keyframes shim{0%,100%{transform:scaleX(.8);opacity:.5}50%{transform:scaleX(1.1);opacity:.9}}
.drift{animation:drift 60s ease-in-out infinite alternate}@keyframes drift{from{transform:translateX(-260px)}to{transform:translateX(260px)}}
.sway{transform-box:fill-box;transform-origin:50% 100%;animation:sway 5s ease-in-out infinite alternate}
.sway.b{animation-duration:7s;animation-delay:-2s}@keyframes sway{from{transform:skewX(-3deg)}to{transform:skewX(3deg)}}
.blob{position:absolute;filter:blur(70px);border-radius:50%;animation:blob 24s ease-in-out infinite alternate}
@keyframes blob{from{transform:translate(-8vw,2vh) scale(1)}to{transform:translate(10vw,-4vh) scale(1.25)}}
.fog{position:absolute;left:-30%;width:160%;height:16vh;filter:blur(24px);background:linear-gradient(90deg,transparent,rgba(255,255,255,.5),transparent);animation:fog 40s ease-in-out infinite alternate}
@keyframes fog{to{transform:translateX(16%)}}
.beam{position:absolute;top:-12%;height:140%;transform-origin:50% 0;filter:blur(8px);background:linear-gradient(180deg,rgba(255,226,150,.6),rgba(255,226,150,0) 78%);animation:pulse 9s ease-in-out infinite alternate}
@keyframes pulse{from{opacity:.35}to{opacity:1}}
.rw{position:absolute;left:50%;top:50%;width:150vmin;height:150vmin;margin:-75vmin 0 0 -75vmin;border-radius:50%;animation:spin 320s linear infinite}
.rw i{position:absolute;inset:0;border-radius:50%}@keyframes spin{to{transform:rotate(360deg)}}
.motes{position:fixed;inset:0;pointer-events:none;z-index:1001;overflow:hidden}
.mote{position:absolute;bottom:-12px;border-radius:50%;background:rgba(255,226,160,.85);box-shadow:0 0 10px rgba(255,210,120,.9);animation:floatup linear infinite}
@keyframes floatup{0%{transform:translateY(0);opacity:0}10%{opacity:.8}100%{transform:translateY(-112vh);opacity:0}}
.scrim{position:fixed;inset:0;pointer-events:none;z-index:1002;
 background:radial-gradient(ellipse 75% 70% at 50% 50%,rgba(5,4,14,.66) 0%,rgba(5,4,14,.42) 55%,rgba(5,4,14,.62) 100%),linear-gradient(180deg,rgba(5,4,14,.35),transparent 20%,transparent 80%,rgba(5,4,14,.5))}

.stage{position:fixed;inset:0;z-index:1003;container-type:size;--u:min(1cqw,1.778cqh);color:var(--card);font-family:var(--body)}
.layer{position:absolute;inset:0;display:flex;flex-direction:column;align-items:center;justify-content:center;text-align:center;
 padding:calc(var(--u)*10) calc(var(--u)*10) calc(var(--u)*15);text-shadow:0 2px 24px rgba(0,0,0,.55)}
.pgwrap,.gapwrap{display:flex;flex-direction:column;align-items:center}
.pgwrap.pa{animation:riseA 1.1s cubic-bezier(.2,.7,.2,1) both}.pgwrap.pb{animation:riseB 1.1s cubic-bezier(.2,.7,.2,1) both}
@keyframes riseA{from{opacity:0;transform:translateY(calc(var(--u)*1.4));filter:blur(8px)}to{opacity:1;transform:none;filter:none}}
@keyframes riseB{from{opacity:0;transform:translateY(calc(var(--u)*1.4));filter:blur(8px)}to{opacity:1;transform:none;filter:none}}
.s-text{font-family:var(--head);font-weight:500;line-height:1.22;margin:0;max-width:calc(var(--u)*82);text-wrap:balance;color:var(--card)}
.s-name{margin-top:calc(var(--u)*2.6);font-family:var(--head);font-weight:600;font-size:calc(var(--u)*2.8);color:var(--yellow)}
.hdr{position:absolute;top:0;left:0;right:0;display:flex;align-items:center;justify-content:center;gap:calc(var(--u)*1.8);padding:calc(var(--u)*2.4) calc(var(--u)*4);text-shadow:0 2px 24px rgba(0,0,0,.6);z-index:2}
.hdr img{height:calc(var(--u)*6.2);max-width:calc(var(--u)*18);object-fit:contain;display:block}
.hdr h1{font-family:var(--head)!important;font-weight:600!important;font-size:calc(var(--u)*4.6)!important;line-height:1!important;margin:0!important;padding:0!important;color:var(--card)!important;letter-spacing:.01em!important}
.meter{position:absolute;left:calc(var(--u)*3);bottom:calc(var(--u)*2.4);display:flex;flex-direction:column;gap:calc(var(--u)*1);padding:calc(var(--u)*1.2) calc(var(--u)*2);border-radius:calc(var(--u)*2);background:rgba(38,42,69,.95);border:calc(var(--u)*.2) solid rgba(255,253,248,.5);text-shadow:none;z-index:2;animation:fadein .8s both}
.meter .mt{font-family:var(--head);font-weight:600;font-size:calc(var(--u)*1.5);color:var(--yellow)}
.mrow{display:flex;gap:calc(var(--u)*2)}
.mc{display:grid;grid-template-columns:auto 1fr auto;align-items:center;column-gap:calc(var(--u)*.7);min-width:calc(var(--u)*9)}
.mr{display:grid;place-items:center;width:calc(var(--u)*2.3);height:calc(var(--u)*2.3);border-radius:50%;background:var(--c);border:calc(var(--u)*.18) solid var(--ink);color:var(--ink);font-family:var(--head);font-weight:700;font-size:calc(var(--u)*1.2)}
.mc .ml{font-weight:800;font-size:calc(var(--u)*1.2);color:var(--card);white-space:nowrap}
.mc b{font-family:var(--head);font-weight:600;font-size:calc(var(--u)*1.5);color:var(--yellow)}
.mc i{grid-column:1/4;display:block;height:calc(var(--u)*.55);border-radius:9px;background:var(--c);width:var(--w);min-width:calc(var(--u)*.55);margin-top:calc(var(--u)*.4);transform-origin:left;animation:grow 1.1s ease-out both}
@keyframes grow{from{transform:scaleX(0)}to{transform:scaleX(1)}}
.qrc{position:absolute;right:calc(var(--u)*2.4);bottom:calc(var(--u)*2.4);width:calc(var(--u)*12.5);background:var(--card);border:calc(var(--u)*.2) solid var(--ink);border-radius:calc(var(--u)*1.8);padding:calc(var(--u)*1) calc(var(--u)*1) calc(var(--u)*.8);text-align:center;text-shadow:none;z-index:2}
.qrc img{display:block;width:100%;height:auto}
.qrc small{display:block;margin-top:calc(var(--u)*.6);font-family:var(--head);font-weight:600;font-size:calc(var(--u)*1.3);color:var(--ink)}
.qrtext{display:block;font-weight:800;font-size:calc(var(--u)*1.1);color:var(--ink);word-break:break-all;padding:calc(var(--u)*1)}
.gapwrap{animation:gapin .3s ease-out both}@keyframes gapin{from{opacity:0;transform:scale(.96)}to{opacity:1;transform:none}}
.gapH{font-family:var(--head);font-weight:600;font-size:calc(var(--u)*6.5);margin:0;color:var(--card)}
.dots{display:flex;gap:calc(var(--u)*1.6);margin-top:calc(var(--u)*3)}
.dots i{width:calc(var(--u)*2.6);height:calc(var(--u)*2.6);border-radius:50%;border:calc(var(--u)*.22) solid var(--ink);opacity:.25;transform:scale(.6);animation:dotpop .25s forwards}
.dots i:nth-child(1){background:var(--yellow)}.dots i:nth-child(2){background:var(--orange)}.dots i:nth-child(3){background:var(--mint)}.dots i:nth-child(4){background:var(--peri)}
@keyframes dotpop{to{opacity:1;transform:none}}
.idleH{font-family:var(--head);font-weight:600;font-size:calc(var(--u)*7.4);line-height:1.02;margin:0;color:var(--card)}
.idleP{font-size:calc(var(--u)*2.4);font-weight:600;color:var(--lilac);margin:calc(var(--u)*1.6) 0 0}
.idleQ{margin-top:calc(var(--u)*3.2);background:var(--card);border:calc(var(--u)*.25) solid var(--ink);border-radius:calc(var(--u)*2.2);padding:calc(var(--u)*1.4);text-shadow:none}
.idleQ img{width:calc(var(--u)*15);height:calc(var(--u)*15);display:block}
.idleQ .qrtext{font-size:calc(var(--u)*2);max-width:calc(var(--u)*40)}
/* ----- light look of the projected screen ----- */
.scrim.light{background:radial-gradient(ellipse 75% 70% at 50% 50%,rgba(245,239,227,.8) 0%,rgba(245,239,227,.6) 55%,rgba(245,239,227,.74) 100%),linear-gradient(180deg,rgba(245,239,227,.4),transparent 20%,transparent 80%,rgba(245,239,227,.55))}
.stage.light{color:var(--ink)}
.stage.light .layer,.stage.light .hdr{text-shadow:0 1px 16px rgba(245,239,227,.9)}
.stage.light .s-text,.stage.light .gapH,.stage.light .idleH,.stage.light .hdr h1{color:var(--ink)!important}
.stage.light .s-name{color:var(--blue)}
.stage.light .idleP{color:#555468}
.stage.light .meter{background:var(--card);border-color:var(--ink)}
.stage.light .meter .mt,.stage.light .mc b{color:var(--blue)}.stage.light .mc .ml{color:var(--ink)}
/* ----- how-to guide ----- */
.guide{position:absolute;inset:0;z-index:5;display:flex;flex-direction:column;align-items:center;justify-content:center;gap:calc(var(--u)*2.6);background:#181A2B;animation:fadein .5s both;text-shadow:none}
.gt{font-family:var(--head);font-weight:600;font-size:calc(var(--u)*4.4);margin:0;line-height:1;color:var(--card)}
.gbody{display:flex;align-items:center;gap:calc(var(--u)*6)}
.gmedia{max-width:calc(var(--u)*72);max-height:calc(var(--u)*38);border-radius:calc(var(--u)*2)}
.gph{position:relative;width:calc(var(--u)*17);height:calc(var(--u)*31);border-radius:calc(var(--u)*3);background:#0f1020;box-shadow:0 0 0 calc(var(--u)*.4) var(--lilac);overflow:hidden}
.gph .gs{position:absolute;inset:calc(var(--u)*.8);border-radius:calc(var(--u)*2.4);overflow:hidden;opacity:0;animation:gsfade 20s infinite}
.gph .gs2{animation-delay:5s}.gph .gs3{animation-delay:10s}.gph .gs4{animation-delay:15s}
@keyframes gsfade{0%{opacity:0}3%{opacity:1}22%{opacity:1}25%{opacity:0}100%{opacity:0}}
.gs1{background:linear-gradient(160deg,#2a2e52,#181a2b)}
.gfr{position:absolute;left:50%;top:46%;width:calc(var(--u)*13);height:calc(var(--u)*13);transform:translate(-50%,-50%)}
.gq{position:absolute;inset:calc(var(--u)*1.2);background:#fff;padding:calc(var(--u)*.5);border-radius:calc(var(--u)*.7)}
.gq img{width:100%;height:100%;display:block}
.gbr{position:absolute;width:calc(var(--u)*2.6);height:calc(var(--u)*2.6);border:calc(var(--u)*.35) solid var(--yellow)}
.gbr.a{left:0;top:0;border-right:0;border-bottom:0}.gbr.b{right:0;top:0;border-left:0;border-bottom:0}
.gbr.c{left:0;bottom:0;border-right:0;border-top:0}.gbr.d{right:0;bottom:0;border-left:0;border-top:0}
.gscan{position:absolute;left:0;right:0;height:calc(var(--u)*.35);background:var(--yellow);box-shadow:0 0 calc(var(--u)*1.5) var(--yellow);animation:gscan 1.8s ease-in-out infinite alternate}
@keyframes gscan{from{top:6%}to{top:92%}}
.gs2{background:linear-gradient(160deg,#2a2e52,#181a2b)}
.glink{position:absolute;left:8%;right:8%;top:20%;background:var(--card);border:calc(var(--u)*.2) solid var(--ink);border-radius:calc(var(--u)*1.6);padding:calc(var(--u)*1.4);color:var(--ink);font-size:calc(var(--u)*1.2)}
.glink small{display:block;color:#555468;font-weight:800}.glink b{display:block;font-family:var(--head);font-weight:600;font-size:calc(var(--u)*.95);word-break:break-all;line-height:1.2}
.gtap{position:absolute;right:20%;top:30%;width:calc(var(--u)*3.2);height:calc(var(--u)*3.2);border-radius:50%;background:rgba(255,201,60,.8);animation:gtap 1.3s ease-out infinite}
@keyframes gtap{0%{transform:scale(.4);opacity:.95}100%{transform:scale(1.7);opacity:0}}
.gform{position:absolute;inset:0;padding:calc(var(--u)*2.4) calc(var(--u)*1.7);display:flex;flex-direction:column;gap:calc(var(--u)*1.3);background:var(--cream)}
.gform h4{font-family:var(--head);font-weight:600;font-size:calc(var(--u)*2.3);margin:0;line-height:1.05;color:var(--ink)}
.gta{background:var(--card);border:calc(var(--u)*.2) solid var(--ink);border-radius:calc(var(--u)*1.2);padding:calc(var(--u)*1.3);height:calc(var(--u)*13);display:flex;flex-direction:column;gap:calc(var(--u)*1)}
.gta span{display:block;height:calc(var(--u)*.9);border-radius:9px;background:#B7B3C9;width:var(--w)}
.gs3 .gta span{width:0;animation:gtype 20s steps(14,end) infinite}
.gs3 .gta span:nth-child(1){animation-delay:10.4s}.gs3 .gta span:nth-child(2){animation-delay:11.6s}.gs3 .gta span:nth-child(3){animation-delay:12.8s}
@keyframes gtype{0%{width:0}6%{width:var(--w)}100%{width:var(--w)}}
.gsend{margin-top:auto;text-align:center;font-family:var(--head);font-weight:600;font-size:calc(var(--u)*1.6);padding:calc(var(--u)*1.2);border-radius:calc(var(--u)*1.4);background:var(--yellow);border:calc(var(--u)*.2) solid var(--ink);color:var(--ink)}
.gs3 .gsend{opacity:.5}
.gs4 .gsend{animation:gpress 20s infinite 15s}
@keyframes gpress{0%,10%{transform:none}12%{transform:scale(.92);filter:brightness(.85)}16%,100%{transform:none}}
.gok{position:absolute;inset:0;display:flex;flex-direction:column;align-items:center;justify-content:center;gap:calc(var(--u)*1.2);background:var(--mint);font-family:var(--head);font-weight:600;font-size:calc(var(--u)*2.5);color:var(--ink);opacity:0;animation:gok 20s infinite 15s;text-align:center;padding:calc(var(--u)*2)}
.gok i{font-style:normal;display:grid;place-items:center;width:calc(var(--u)*5.5);height:calc(var(--u)*5.5);border-radius:50%;background:var(--card);border:calc(var(--u)*.22) solid var(--ink);font-family:var(--body);font-weight:800;font-size:calc(var(--u)*3)}
@keyframes gok{0%,15%{opacity:0;transform:scale(.9)}19%,100%{opacity:1;transform:none}}
.gsteps{list-style:none;margin:0;padding:0;display:grid;gap:calc(var(--u)*1.2);width:calc(var(--u)*44)}
.gsteps li{display:flex;gap:calc(var(--u)*1.8);align-items:center;padding:calc(var(--u)*1) calc(var(--u)*1.8);background:var(--navy2);border:calc(var(--u)*.2) solid rgba(255,253,248,.28);border-radius:calc(var(--u)*2);opacity:.55;animation:glit 20s infinite}
.gsteps .gl2{animation-delay:5s}.gsteps .gl3{animation-delay:10s}.gsteps .gl4{animation-delay:15s}
@keyframes glit{0%{opacity:.55;transform:none;border-color:rgba(255,253,248,.28)}3%{opacity:1;transform:scale(1.03);border-color:var(--yellow)}22%{opacity:1;transform:scale(1.03);border-color:var(--yellow)}25%{opacity:.55;transform:none;border-color:rgba(255,253,248,.28)}100%{opacity:.55;transform:none;border-color:rgba(255,253,248,.28)}}
.gsteps b{flex:none;width:calc(var(--u)*4);height:calc(var(--u)*4);border-radius:50%;display:grid;place-items:center;border:calc(var(--u)*.2) solid var(--ink);color:var(--ink);font-family:var(--head);font-size:calc(var(--u)*2.3);font-weight:700}
.gsteps .gl1 b{background:var(--yellow)}.gsteps .gl2 b{background:var(--orange)}.gsteps .gl3 b{background:var(--mint)}.gsteps .gl4 b{background:var(--peri)}
.gsteps h3{margin:0;font-family:var(--head);font-weight:600;font-size:calc(var(--u)*2.5);line-height:1.05;color:var(--card)}
.gsteps p{margin:calc(var(--u)*.3) 0 0;font-size:calc(var(--u)*1.4);font-weight:600;color:var(--lilac);line-height:1.25}
.stage.light .guide{background:#F5EFE3}
.stage.light .gt,.stage.light .gsteps h3{color:var(--ink)}
.stage.light .gsteps li{background:var(--card);border-color:rgba(24,26,43,.35)}
.stage.light .gsteps p{color:#555468}
/* ----- floating reactions ----- */
.mlayer{pointer-events:none}
.fxl{position:fixed;inset:0;z-index:1004;container-type:size;--u:min(1cqw,1.778cqh);pointer-events:none;overflow:hidden}
.fl{position:absolute;bottom:calc(var(--u)*19);line-height:1;animation:flup 4.2s ease-out both}
@keyframes flup{0%{transform:translate(0,0) scale(.6);opacity:0}8%{opacity:1}100%{transform:translate(var(--dx),calc(var(--u)*-42)) scale(1.35);opacity:0}}
@media (prefers-reduced-motion:reduce){.scene,.mote,.blob,.beam,.rw,.fog{animation:none!important}}
"""

# ----- phone and admin pages -----
THEME_LIGHT = ("--bg:#F5EFE3;--card:#FFFDF8;--ink:#181A2B;--muted:#555468;--line:#181A2B;--soft:rgba(24,26,43,.07);"
               "--soft2:rgba(24,26,43,.14);--field:#FFFDF8;")
THEME_DARK = ("--bg:#181A2B;--card:#262A45;--ink:#FFFDF8;--muted:#B7B3C9;--line:rgba(255,253,248,.4);--soft:rgba(255,253,248,.08);"
              "--soft2:rgba(255,253,248,.18);--field:#1D2038;")


def theme_css(mode):
    if mode == "dark":
        return ":root{" + THEME_DARK + "color-scheme:dark}"
    if mode == "light":
        return ":root{" + THEME_LIGHT + "color-scheme:light}"
    return ":root{" + THEME_LIGHT + "color-scheme:light}@media (prefers-color-scheme: dark){:root{" + THEME_DARK + "color-scheme:dark}}"


def appearance():
    ss = st.session_state
    if "appearance" not in ss:
        ss["appearance"] = {"light": "Light", "dark": "Dark"}.get(st.query_params.get("theme", ""), "Auto")
    return {"Auto": "auto", "Light": "light", "Dark": "dark"}.get(ss.get("appearance") or "Auto", "auto")


def appearance_control():
    """Small Auto / Light / Dark switch pinned to the top-right corner."""
    with st.container(key="appbox"):
        if hasattr(st, "segmented_control"):
            st.segmented_control("Appearance", ["Auto", "Light", "Dark"], key="appearance", label_visibility="collapsed")
        else:
            st.radio("Appearance", ["Auto", "Light", "Dark"], key="appearance", horizontal=True, label_visibility="collapsed")


def choice(label, options, key, value, format_func=str, on_change=None, args=()):
    """A row of buttons to pick one option (falls back to radio buttons on older Streamlit)."""
    if key not in st.session_state:
        st.session_state[key] = value
    if hasattr(st, "segmented_control"):
        return st.segmented_control(label, options, key=key, format_func=format_func, on_change=on_change, args=args)
    return st.radio(label, options, key=key, horizontal=True, format_func=format_func, on_change=on_change, args=args)


WIDGETS = ('[data-testid="stMarkdownContainer"],[data-testid="stWidgetLabel"],[data-testid="stTab"],[data-testid="stCheckbox"],'
           '[data-testid="stToggle"],[data-testid="stSlider"],[data-testid="stSelectSlider"],[data-testid="stExpander"],'
           '[data-testid="stFileUploader"],[data-testid="stAlert"],[data-testid="stColorPicker"],[data-testid="stCaptionContainer"],'
           '[data-testid="stRadio"],[data-testid="stButtonGroup"]')

CSS_PAGES = """
html,body,.stApp,[data-testid="stAppViewContainer"],[data-testid="stMain"]{background:var(--bg)!important;color:var(--ink)}
:is(""" + WIDGETS + """) *{color:var(--ink)!important}
:is(""" + WIDGETS + """) :is(p,label,span,div,li,small,summary):not([data-testid="stIconMaterial"]){font-family:var(--body)!important}
[data-testid="stCaptionContainer"] *,.stApp small{color:var(--muted)!important}
.stApp h1,.stApp h2,.stApp h3,.stApp [data-testid="stHeading"] *,.hero{font-family:var(--head)!important;font-weight:600!important;letter-spacing:0!important;color:var(--ink)!important}
.eyebrow{font-family:var(--head);font-weight:600;font-size:.85rem;letter-spacing:.14em;text-transform:uppercase;color:var(--orange);margin:.2rem 0 .1rem}
.hero{font-size:2.6rem;line-height:1.04;margin:.1rem 0 .3rem}
.sub{color:var(--muted);font-size:1.05rem;margin:0 0 .9rem;font-weight:600}
.st-key-appbox{position:fixed;top:10px;right:12px;z-index:1000;width:auto!important;background:var(--card);border:2px solid var(--line);border-radius:99px;padding:2px}
.st-key-appbox [data-testid="stButtonGroup"] button{min-height:2rem!important;padding:0 .85rem!important;font-size:.85rem!important}
[class*="st-key-card"]{background:var(--card)!important;border:2px solid var(--line)!important;border-radius:18px!important;padding:.35rem .5rem}
[data-baseweb="input"],[data-baseweb="base-input"],[data-baseweb="textarea"],[data-testid="stTextInputRootElement"],[data-testid="stTextAreaRootElement"],[data-testid="stNumberInputContainer"]{background:var(--field)!important;border:2px solid var(--line)!important;border-radius:14px!important;box-shadow:none!important}
[data-baseweb="input"] input,[data-baseweb="base-input"] input,[data-baseweb="textarea"] textarea,.stTextInput input,.stTextArea textarea{background:transparent!important;color:var(--ink)!important;-webkit-text-fill-color:var(--ink)!important;font-family:var(--body)!important;font-size:1.08rem}
input::placeholder,textarea::placeholder{color:var(--muted)!important;-webkit-text-fill-color:var(--muted)!important;opacity:.8!important}
[data-baseweb="input"]:focus-within,[data-baseweb="base-input"]:focus-within,[data-baseweb="textarea"]:focus-within,[data-testid="stTextInputRootElement"]:focus-within,[data-testid="stTextAreaRootElement"]:focus-within{border-color:var(--ink)!important;box-shadow:0 0 0 3px var(--yellow)!important}
.stButton button,.stDownloadButton button{border:2px solid var(--line)!important;border-radius:14px!important;background:var(--card)!important;color:var(--ink)!important;min-height:2.9rem;font-weight:800}
.stButton button *,.stDownloadButton button *{color:inherit!important;font-family:var(--body)!important}
.stButton button:hover,.stDownloadButton button:hover{background:var(--soft2)!important}
.stButton button[kind="primary"],.stButton button[data-testid="stBaseButton-primary"],.stDownloadButton button[kind="primary"]{background:var(--yellow)!important;color:#181A2B!important;border-color:#181A2B!important;font-size:1.1rem}
.stButton button[kind="primary"] *,.stButton button[data-testid="stBaseButton-primary"] *{color:#181A2B!important;font-family:var(--head)!important;font-weight:600}
.stButton button:disabled,.stDownloadButton button:disabled{opacity:.45!important}
[data-testid="stButtonGroup"] button{border:2px solid var(--line)!important;border-radius:99px!important;background:var(--card)!important;color:var(--ink)!important;min-height:2.4rem;font-weight:800}
[data-testid="stButtonGroup"] button *{color:inherit!important}
[data-testid="stButtonGroup"] button[aria-checked="true"],[data-testid="stButtonGroup"] button[aria-pressed="true"],[data-testid="stBaseButton-pillsActive"],[data-testid="stBaseButton-segmented_controlActive"]{background:var(--yellow)!important;color:#181A2B!important;border-color:#181A2B!important}
[data-testid="stButtonGroup"] button[aria-checked="true"] *,[data-testid="stButtonGroup"] button[aria-pressed="true"] *,[data-testid="stBaseButton-pillsActive"] *,[data-testid="stBaseButton-segmented_controlActive"] *{color:#181A2B!important}
[data-baseweb="tab-list"]{gap:.5rem;border-bottom:2px solid var(--soft2)}
[data-baseweb="tab"] *{font-family:var(--head)!important;font-weight:600!important;font-size:1.1rem!important;color:var(--muted)!important}
[data-baseweb="tab"][aria-selected="true"] *{color:var(--ink)!important}
[data-baseweb="tab-highlight"]{background:var(--yellow)!important;height:4px!important;border-radius:4px}
[data-baseweb="tab-border"]{background:transparent!important}
[data-testid="stExpander"] details{border:2px solid var(--line)!important;border-radius:16px!important;background:var(--card)!important}
[data-testid="stFileUploaderDropzone"]{background:var(--card)!important;border:2px dashed var(--line)!important;border-radius:16px!important}
[data-testid="stFileUploaderDropzone"] button{background:var(--card)!important;color:var(--ink)!important;border:2px solid var(--line)!important;border-radius:12px!important}
[data-testid="stFileUploaderDropzone"] button *{color:var(--ink)!important}
label:has(input[role="switch"]:not(:checked)) > div:nth-of-type(1){background:var(--soft2)!important;box-shadow:inset 0 0 0 2px var(--line)}
[data-testid="stAlert"]{background:rgba(255,201,60,.25)!important;border:2px solid var(--line)!important;border-radius:14px!important}
[class*="st-key-rx_"] button{padding:.5rem 0;border-radius:20px!important;min-height:3.6rem}
[class*="st-key-rx_"] button p{font-size:2rem!important;line-height:1.2}
[class*="st-key-qf_"] button,[class*="st-key-qr_"] button,[class*="st-key-qa_"] button,[class*="st-key-qx_"] button{min-height:3.1rem;font-size:1.4rem!important}
[class*="st-key-qf_"] button p,[class*="st-key-qr_"] button p,[class*="st-key-qa_"] button p,[class*="st-key-qx_"] button p{font-size:1.7rem!important;font-weight:800!important;line-height:1}
.lks{display:grid;gap:12px;margin-top:.4rem}
.lk{display:flex;align-items:center;gap:14px;background:var(--card);border:2px solid var(--line);border-radius:18px;padding:14px 16px;text-decoration:none!important;color:var(--ink)}
.lk:hover{background:var(--soft2)}
.lkn{display:grid;place-items:center;flex:none;width:48px;height:48px;border-radius:50%;border:2px solid #181A2B;font-family:var(--head);font-weight:700;font-size:1.3rem;color:#181A2B}
.lkt{display:grid;gap:1px;min-width:0}
.lkt b{font-family:var(--head);font-weight:600;font-size:1.3rem;color:var(--ink)}
.lkt small{font-weight:700;font-size:1rem;color:var(--muted)}
.lkt em{font-style:normal;font-weight:700;font-size:.85rem;color:var(--muted);word-break:break-all;opacity:.85}
.tiles{display:grid;grid-template-columns:repeat(4,1fr);gap:12px;margin:.4rem 0 .8rem}
@media (max-width:760px){.tiles{grid-template-columns:repeat(2,1fr)}}
.tile{display:flex;align-items:center;gap:12px;background:var(--card);border:2px solid var(--line);border-radius:18px;padding:12px 14px}
.num{display:grid;place-items:center;min-width:54px;height:54px;padding:0 14px;border-radius:99px;border:2px solid #181A2B;font-family:var(--head);font-weight:700;font-size:1.4rem;color:#181A2B;white-space:nowrap;flex:none}
.lab{font-weight:800;color:var(--ink);line-height:1.15;font-size:1.02rem}
.callout{background:var(--yellow);border:2px solid #181A2B;border-radius:16px;padding:12px 18px;color:#181A2B;font-weight:800;font-size:1.15rem;margin:.2rem 0 .3rem}
.callout small{font-weight:700;margin-left:8px;color:#181A2B!important}
.snip{color:var(--muted);font-size:1.05rem;margin:.2rem 0 1rem;font-weight:600}
.qn{display:grid;place-items:center;width:46px;height:46px;border-radius:50%;border:2px solid #181A2B;font-family:var(--head);font-weight:700;font-size:1.2rem;color:#181A2B}
.qname{font-family:var(--head);font-weight:600;font-size:1.25rem;color:var(--ink);line-height:1.2}
.qcat{display:inline-block;margin-left:10px;padding:1px 11px;border-radius:99px;border:2px solid #181A2B;color:#181A2B;font-size:.82rem;font-weight:800;font-family:var(--body);vertical-align:middle}
.qmeta{color:var(--muted);font-size:.95rem;margin-left:10px;font-weight:700;font-family:var(--body)}
.qtext{font-size:1.12rem;line-height:1.45;color:var(--ink);margin:.3rem 0 0;font-weight:600}
.done{text-align:center;padding:1.2rem 0;color:var(--ink)}
.done .hero{font-size:2.4rem}
.pos{display:inline-block;background:var(--card);border:2px solid var(--line);border-radius:20px;padding:12px 26px;margin-top:.8rem;color:var(--ink);font-weight:700}
.pos b{font-family:var(--head);font-weight:600;font-size:2.6rem;color:var(--orange);display:block;line-height:1}
"""


def inject(*blocks):
    st.html("<style>" + "".join(blocks) + "</style>")


# --------------------------------------------------------------------------- #
# Page 1: phones
# --------------------------------------------------------------------------- #
def cmd_react(kind):
    ss = st.session_state
    if time.time() - ss.get("rx_t", 0) < 0.6:      # one tap at a time per phone
        return
    ss["rx_t"] = time.time()
    ss["rx_status"] = send_reaction(kind)


@st.fragment(run_every=8)
def react_panel():
    if not reactions_enabled():
        st.caption("Reactions are paused for now. Please check back in a moment.")
        return
    st.caption("Tap to cheer. Your reaction floats up on the big screen.")
    cols = st.columns(5)
    for col, (kind, emoji) in zip(cols, REACTIONS.items()):
        col.button(emoji, key=f"rx_{kind}", on_click=cmd_react, args=(kind,), use_container_width=True)
        col.caption(REACTION_LABELS[kind])
    if st.session_state.get("rx_status") == "busy":
        st.caption("Lots of cheering at once! Try again in a moment.")


def site_header():
    with conn() as c:
        return get_settings(c)["header"] or "Testimony Wall"


def page_head(eyebrow, title, sub=""):
    st.html(f'<div class="eyebrow">{_html.escape(eyebrow)}</div><div class="hero">{title}</div>' + (f'<p class="sub">{sub}</p>' if sub else ""))


def share_form():
    ss = st.session_state
    if ss.get("sent"):
        r = ss["sent"]
        if r["status"] == "pending":
            note, extra = "Our team will take a quick look, then your testimony joins the line.", ""
        else:
            note = "Your testimony is in the line. Keep an eye on the screen."
            extra = f'<div class="pos"><b>#{r["pos"]}</b><span>in line · about {fmt_secs(r["eta"])} to go</span></div>'
        st.html(f'<div class="done"><div class="hero">Thank you for sharing</div><p class="sub">{note}</p>{extra}</div>')
        if st.button("Share another"):
            ss.pop("sent")
            ss.pop("body", None)
            st.rerun()
        return

    page_head(site_header(), "What has God done for you?",
              f"Share it in your own words, up to {MAX_WORDS} words. Long stories are shown in parts.")
    cats = get_cats()
    options = list(cats)
    with st.container(border=True, key="card_form"):
        st.caption("Pick a category")
        if hasattr(st, "pills"):
            cat = st.pills("Category", options, default=options[0], format_func=lambda k: cats[k][0], label_visibility="collapsed")
        else:
            cat = st.radio("Category", options, format_func=lambda k: cats[k][0], horizontal=True)
        name = st.text_input("Your name (optional)", max_chars=30, placeholder="Leave blank to stay anonymous")
        body = st.text_area("Your testimony", key="body", height=240, max_chars=6000,
                            placeholder="Type or paste here. Tip: tap the microphone on your keyboard to speak it.")
        n = words(body)
        st.caption(f"{n} / {MAX_WORDS} words" + ("  ·  too long, please shorten it" if n > MAX_WORDS else ""))
        wait = SEND_COOLDOWN - (time.time() - ss.get("last_sent", 0))
        if st.button("Send my testimony", type="primary", use_container_width=True, disabled=n < 5 or n > MAX_WORDS):
            if wait > 0:
                st.warning(f"Please wait {int(wait) + 1} seconds before sending another.")
            else:
                ss["sent"] = add_testimony(name, body, cat or options[0])
                ss["last_sent"] = time.time()
                st.rerun()


def view_submit():
    inject(CSS_CHROME, theme_css(appearance()), CSS_PAGES, ".block-container{max-width:560px;padding-top:4.2rem}")
    appearance_control()
    t_share, t_cheer = st.tabs(["Share a testimony", "Cheer 🙌"])
    with t_share:
        share_form()
    with t_cheer:
        react_panel()


# --------------------------------------------------------------------------- #
# Page 2: the full-screen display
# --------------------------------------------------------------------------- #
def view_screen():
    inject(CSS_CHROME, CSS_SCREEN)
    st.html(f'<div class="motes">{motes_markup()}</div>')          # sent once; it never changes

    @st.fragment(run_every=0.5)
    def loop():
        ss = st.session_state
        sn = safe_tick()
        if sn is not None:
            shown = (sn["phase"], sn["live_id"], sn["page_idx"])
            if ss.get("disp_key") != shown:                # something new is on screen: flip the animation name
                ss["disp_key"], ss["disp_seq"] = shown, ss.get("disp_seq", 0) + 1
            sn["seq"] = ss.get("disp_seq", 0)
            try:
                ss["screen_parts"] = (bg_html(sn["scene"], sn["prev_scene"], sn["screen_theme"] == "light"),
                                      stage_html(sn), meter_layer(sn, meter_counts(sn)), fx_html(sn))
            except Exception as ex:                      # keep showing the last good picture
                print("screen refresh skipped:", type(ex).__name__, ex, flush=True)
        for part in ss.get("screen_parts", ("", "", "", "")):
            st.html(part or "<span></span>")

    loop()


# --------------------------------------------------------------------------- #
# Page 3: the operator console
# --------------------------------------------------------------------------- #
def cmd_text(key, state_key):
    v = st.session_state.get(state_key)
    if v is None:
        return
    with conn(True) as c:
        put_setting(c, key, str(v).strip())


def view_operator():
    inject(CSS_CHROME, theme_css(appearance()), CSS_PAGES, ".block-container{max-width:1180px;padding-top:4.2rem}")
    appearance_control()
    if OPERATOR_PIN and not st.session_state.get("op_ok"):
        page_head("Admin", "Operator console", "Enter the PIN to continue.")
        pin = st.text_input("PIN", type="password", label_visibility="collapsed")
        if pin and hmac.compare_digest(pin, OPERATOR_PIN):
            st.session_state["op_ok"] = True
            st.rerun()
        return

    page_head(site_header() + " · Admin", "Operator console",
              "Open <b>?view=screen</b> on the projector computer. This page only controls it.")
    with conn() as c:
        s = get_settings(c)
    tab_q, tab_s, tab_c, tab_d = st.tabs(["Queue", "Screen", "Categories", "Data"])
    with tab_q:
        queue_tab(s)
    with tab_s:
        screen_tab(s)
    with tab_c:
        categories_tab()
    with tab_d:
        data_tab()


def queue_tab(s):
    guide_active = s["guide_until"] > time.time()
    simulated = stats()["test"]
    a, b, g = st.columns(3)
    a.button("Pause" if s["running"] else "Go live", on_click=cmd_toggle_run, use_container_width=True, type="primary")
    b.button("Next testimony", on_click=cmd_skip, use_container_width=True)
    g.button("Hide guide" if guide_active else "Show how-to guide", on_click=cmd_guide, args=(not guide_active,),
             use_container_width=True, help="Plays the animated guide on the screen. The queue waits while it is showing.")
    st.caption("On screen now: too long? Cut it short. Too fast? Add time.")
    t1, t2, t3 = st.columns(3)
    t1.button("Shorter by 10 s", on_click=cmd_adjust, args=(10,), use_container_width=True)
    t2.button("Shorter by 5 s", on_click=cmd_adjust, args=(5,), use_container_width=True)
    t3.button("Add 5 s", on_click=cmd_adjust, args=(-5,), use_container_width=True)
    c1, c2, c3 = st.columns(3)
    c1.button("Approve all waiting", on_click=cmd_approve_all, use_container_width=True)
    c2.button("Simulate 100 messages", on_click=cmd_load_test, use_container_width=True,
              help="Adds 100 varied sample testimonies at once to test how the line copes.")
    c3.button(f"Remove simulated ({simulated})", on_click=cmd_clear_test, use_container_width=True, disabled=simulated == 0)

    gc, pc = st.columns(2)
    gc.slider("Pause between testimonies (seconds)", 1, 10, int(s["gap"]), key="set_gap", disabled=not s["show_thanks"],
              help="Used while the thank-you slide is on.", on_change=cmd_setting, args=("gap", "set_gap"))
    pc.select_slider("Reading pace (words per second)", options=[2.0, 2.4, 2.8, 3.2, 3.6], value=s["pace"], key="set_pace",
                     on_change=cmd_setting, args=("pace", "set_pace"))
    tc, rc, hc = st.columns(3)
    tc.toggle("Auto-approve", value=s["auto"], key="set_auto", on_change=cmd_setting, args=("auto", "set_auto", bool))
    rc.toggle("Reactions", value=s["reactions"], key="set_rx", on_change=cmd_setting, args=("reactions", "set_rx", bool),
              help="Switch off if the Wi-Fi gets busy. Phones stop sending reactions straight away.")
    hc.toggle("Thank-you slide", value=s["show_thanks"], key="q_thanks", on_change=cmd_setting, args=("show_thanks", "q_thanks", bool),
              help="Off: each testimony goes straight to the next, with no pause.")

    @st.fragment(run_every=3)
    def live_panel():
        sn, stt = peek(), stats()
        tiles = [(stt["received"], "received", "#FFC93C"), (stt["queued"], "waiting", "#FF7A1A"),
                 (stt["shown"], "shown", "#7ADFB0"), (fmt_secs(stt["eta"]), "to clear the line", "#9DB4FF")]
        st.html('<div class="tiles">' + "".join(
            f'<div class="tile"><span class="num" style="background:{col}">{n}</span><span class="lab">{lab}</span></div>'
            for n, lab, col in tiles) + '</div>')

        if sn["live"]:
            lv = sn["live"]
            ref = sn["now"] if sn["running"] else (sn["paused_at"] or sn["now"])
            left = max(0, round(sn["dur"] - (ref - sn["t0"])))
            st.html(f'<div class="callout">On screen: {_html.escape(lv["name"])}'
                    f'<small>part {sn["page_idx"] + 1} of {len(sn["pages"])} · {lv["words"]} words · about {left} s left</small></div>'
                    f'<p class="snip">{_html.escape(lv["text"][:220])}{"…" if len(lv["text"]) > 220 else ""}</p>')
        else:
            msg = "Pause in progress" if sn["phase"] == "gap" else "Nothing on screen. Waiting for testimonies."
            if sn["guide_on"]:
                msg = "The how-to guide is showing. The queue is waiting."
            st.html(f'<div class="callout">{msg}</div><p class="snip"></p>')

        with conn() as c:
            pend = [dict(r) for r in c.execute("SELECT * FROM t WHERE status='pending' ORDER BY sort_key LIMIT 20")]
            queue = [dict(r) for r in c.execute(
                "SELECT * FROM t WHERE status='queued' ORDER BY sort_key,id LIMIT ?", (25 if stt["queued"] <= 200 else 10,))]
        if pend:
            st.subheader(f"Needs review ({stt['pending']})")
            rows(pend, "pend")
        st.subheader(f"Up next ({stt['queued']})")
        if queue:
            rows(queue, "q")
            if stt["queued"] > len(queue):
                st.caption(f"+ {stt['queued'] - len(queue)} more waiting, all safely in order")
        else:
            st.caption("The line is empty. New testimonies appear here the moment they are sent.")

    live_panel()


def screen_tab(s):
    if "localhost" in PUBLIC_URL:
        st.warning("PUBLIC_URL is not set, so the QR code points to localhost and will not work on phones. "
                   "Set the PUBLIC_URL variable to your public address (on Railway: Variables tab).")
    if not qr_svg(f"{PUBLIC_URL}/?view=submit"):
        st.error(f"The QR code could not be drawn ({QR_ERROR}). The screen shows the web address instead.")
    st.text_input("Header shown at the top of the screen", value=s["header"], max_chars=40, key="set_header",
                  help="Leave it empty to hide the header.", on_change=cmd_text, args=("header", "set_header"))
    choice("Screen look", ["dark", "light"], "set_theme", s["screen_theme"], format_func=str.title,
           on_change=cmd_text, args=("screen_theme", "set_theme"))
    st.toggle("Show the QR code on the screen", value=s["show_qr"], key="set_qr",
              on_change=cmd_setting, args=("show_qr", "set_qr", bool))
    st.toggle("Show the ranking meter (which kinds of testimonies are most common tonight)", value=s["show_meter"], key="set_meter",
              on_change=cmd_setting, args=("show_meter", "set_meter", bool))
    st.caption("The thank-you slide has its own switch on the Queue tab.")

    st.subheader("How-to guide")
    st.caption("An animated guide (scan, open the link, type, send). Show it from the Queue tab at the start or any time. "
               "The queue waits while it is showing.")
    st.toggle("Also play the guide whenever the line is empty", value=s["guide_idle"], key="set_guide_idle",
              on_change=cmd_setting, args=("guide_idle", "set_guide_idle", bool))
    st.text_input("Use my own video or GIF instead (optional web link, .mp4 / .webm / .gif)", value=s["guide_url"],
                  key="set_guide_url", on_change=cmd_guide_url, placeholder="https://…")

    st.subheader("Logo")
    uri = logo_uri(s["logo_v"])
    if uri:
        st.html(f'<img src="{uri}" alt="Current logo" style="height:64px;max-width:240px;object-fit:contain;'
                'background:rgba(128,128,160,.15);border-radius:14px;padding:6px">')
    gen = st.session_state.get("logo_gen", 0)
    up = st.file_uploader("Upload a logo (PNG, JPG, WebP or SVG, up to 600 KB)",
                          type=["png", "jpg", "jpeg", "webp", "svg"], key=f"logo_up_{gen}")
    left, right = st.columns(2)
    if up is not None and left.button("Use this logo", type="primary", use_container_width=True):
        err = save_logo(up.getvalue())
        if err:
            st.error(err)
        else:
            st.session_state["logo_gen"] = gen + 1
            st.rerun()
    if uri and right.button("Remove logo", use_container_width=True):
        clear_logo()
        st.rerun()


def categories_tab():
    ss = st.session_state
    st.caption("People pick one of these when they send a testimony, and the ranking meter on the screen counts them. "
               "A hidden category disappears from phones, but its testimonies stay. A category with testimonies can be hidden, not deleted.")
    if ss.get("cat_msg"):
        st.info(ss.pop("cat_msg"))
    usage = category_usage()
    with conn() as c:
        cats = c.execute("SELECT * FROM categories ORDER BY sort, rowid").fetchall()
    for r in cats:
        k, n = r["key"], usage.get(r["key"], 0)
        c1, c2, c3, c4, c5 = st.columns([3, 0.9, 1.1, 0.7, 1.1], vertical_alignment="center")
        c1.text_input("Name", value=r["label"], key=f"cl_{k}", label_visibility="collapsed", max_chars=24,
                      on_change=cmd_cat_edit, args=(k,), help=f"{n} testimonies use this category")
        c2.color_picker("Colour", value=r["color"], key=f"cc_{k}", label_visibility="collapsed",
                        on_change=cmd_cat_edit, args=(k,))
        c3.checkbox("Show", value=bool(r["active"]), key=f"ca_{k}", on_change=cmd_cat_edit, args=(k,))
        c4.button("↑", key=f"cu_{k}", on_click=cmd_cat_move, args=(k,), help="Move up")
        c5.button("Delete", key=f"cd_{k}", on_click=cmd_cat_delete, args=(k,), disabled=n > 0,
                  help="Only categories with no testimonies can be deleted. Untick Show to hide it instead." if n else "Delete this category")
    st.subheader("Add a category")
    a, b, c = st.columns([3, 0.9, 1.6], vertical_alignment="center")
    a.text_input("New category name", key="new_cat_name", max_chars=24, placeholder="e.g. Family restored",
                 label_visibility="collapsed")
    b.color_picker("New colour", value="#f472b6", key="new_cat_color", label_visibility="collapsed")
    c.button("Add category", type="primary", on_click=cmd_cat_add, use_container_width=True)


def data_tab():
    stt = stats()
    st.html(f'<p class="sub">{stt["received"]} testimonies are saved in the database · {stt["shown"]} already shown.</p>')
    st.download_button("Download everything as CSV", export_csv(), file_name="testimonies.csv", mime="text/csv")
    st.caption(f"Database file: {os.path.abspath(DB_PATH)}")

    st.subheader("Delete testimonies")
    ss = st.session_state
    if not has_delete_pw():
        st.caption("Nothing can be deleted until a delete password is set.")
        p1 = st.text_input("New delete password", type="password", key="dp1")
        p2 = st.text_input("Type it again", type="password", key="dp2")
        if st.button("Set delete password", type="primary"):
            if len(p1) < 4:
                st.error("Use at least 4 characters.")
            elif p1 != p2:
                st.error("The two passwords do not match.")
            else:
                set_delete_pw(p1)
                st.rerun()
        return

    locked = ss.get("del_locked_until", 0) - time.time()
    scope = choice("What should be deleted?", ["Testimonies already shown", "Everything"], "del_scope", "Testimonies already shown") or "Testimonies already shown"
    pw = st.text_input("Delete password", type="password", key="del_pw_in")
    sure = st.checkbox("Yes, delete. A backup copy is saved first.", key="del_sure")
    if locked > 0:
        st.error(f"Too many wrong passwords. Try again in {int(locked) + 1} seconds.")
    elif st.button("Delete", type="primary", disabled=not (pw and sure)):
        if check_delete_pw(pw):
            ss["del_fails"] = 0
            path = delete_data("all" if scope == "Everything" else "done")
            st.success(f"Deleted. A backup was saved to {path}")
        else:
            ss["del_fails"] = ss.get("del_fails", 0) + 1
            if ss["del_fails"] >= 5:
                ss["del_locked_until"] = time.time() + 60
                ss["del_fails"] = 0
            st.error("That password is not right.")
    with st.expander("Change the delete password"):
        old = st.text_input("Current password", type="password", key="cp0")
        n1 = st.text_input("New password", type="password", key="cp1")
        n2 = st.text_input("New password again", type="password", key="cp2")
        if st.button("Change password"):
            if not check_delete_pw(old):
                st.error("The current password is not right.")
            elif len(n1) < 4 or n1 != n2:
                st.error("Use at least 4 characters, and type the new password twice the same way.")
            else:
                set_delete_pw(n1)
                st.success("Password changed.")


def rows(items, kind):
    allc = get_cats(False)
    for n, it in enumerate(items, 1):
        label, color = cat_info(it["cat"], allc)
        text = it["text"]
        excerpt = text[:240] + ("…" if len(text) > 240 else "")
        with st.container(border=True, key=f"card_{kind}{it['id']}"):
            left, mid, b1, b2 = st.columns([0.8, 7, 1, 1], vertical_alignment="center")
            left.html(f'<span class="qn" style="background:{color}">{n}</span>')
            mid.html(f'<div class="qname">{_html.escape(it["name"])}<span class="qcat" style="background:{color}">{_html.escape(label)}</span>'
                     f'<span class="qmeta">{it["words"]} words</span></div><p class="qtext">{_html.escape(excerpt)}</p>')
            if kind == "q":
                b1.button("↑", key=f"qf_{it['id']}", help="Move to the front", on_click=cmd_front, args=(it["id"],), use_container_width=True)
                b2.button("✕", key=f"qr_{it['id']}", help="Remove", on_click=cmd_set_status, args=(it["id"], "rejected"), use_container_width=True)
            else:
                b1.button("✓", key=f"qa_{it['id']}", help="Approve", on_click=cmd_set_status, args=(it["id"], "queued"), use_container_width=True)
                b2.button("✕", key=f"qx_{it['id']}", help="Reject", on_click=cmd_set_status, args=(it["id"], "rejected"), use_container_width=True)


def landing():
    inject(CSS_CHROME, theme_css(appearance()), CSS_PAGES, ".block-container{max-width:560px;padding-top:4.2rem}")
    appearance_control()
    page_head(site_header(), "Choose a page", "Bookmark the ones you need. Phones use the first one; the QR code opens it.")
    base = PUBLIC_URL
    items = [("1", "#FFC93C", "Phones", "Send a testimony and cheer", "/share"),
             ("2", "#FF7A1A", "Projector", "The full-screen display", "/?view=screen"),
             ("3", "#7ADFB0", "Media desk", "The operator console", "/?view=operator")]
    cards = "".join(
        f'<a class="lk" href="{href}" target="_self"><span class="lkn" style="background:{col}">{n}</span>'
        f'<span class="lkt"><b>{title}</b><small>{_html.escape(sub)}</small><em>{_html.escape(base + href)}</em></span></a>'
        for n, col, title, sub, href in items)
    st.html(f'<div class="lks">{cards}</div>')


def main():
    view = st.query_params.get("view", "")
    {"submit": view_submit, "classic": view_submit, "screen": view_screen, "operator": view_operator}.get(view, landing)()


if __name__ == "__main__":
    main()
