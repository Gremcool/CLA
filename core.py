"""Pieces shared by the Streamlit app (app.py) and the fast phone server (server.py).
Nothing in here imports Streamlit, so the phone server stays light."""
import json
import re
import sqlite3

MAX_WORDS = 600          # longest testimony people may send
PAGE_WORDS = 36          # a long testimony is shown in parts of about this size
SEND_COOLDOWN = 20       # seconds a phone must wait before sending another
BLOCKED = {"fuck", "shit", "bitch", "damn"}   # anything with these waits for review; edit freely

# The starting categories. The admin can rename, recolour, hide, reorder, add and delete them
# in the Categories tab; after the first start they live in the database, not here.
DEFAULT_CATS = [
    ("healing", "Healing", "#34d399"),
    ("provision", "Provision", "#fbbf24"),
    ("salvation", "Salvation", "#fb7185"),
    ("breakthrough", "Breakthrough", "#a78bfa"),
    ("thanks", "Thanksgiving", "#38bdf8"),
    ("protection", "Protection", "#60a5fa"),
    ("promotion", "Promotion", "#f472b6"),
]
REACTIONS = {"smile": "😊", "clap": "👏", "love": "❤️", "hallelujah": "🙌", "wow": "😮"}
REACTION_LABELS = {"smile": "Smile", "clap": "Clap", "love": "Love it", "hallelujah": "Hallelujah", "wow": "Wow"}
DEFAULTS = {"gap": "2", "pace": "2.8", "auto": "1", "running": "1",
            "header": "Testimony", "show_qr": "1", "show_thanks": "1", "logo_v": "0",
            "show_meter": "1", "reactions": "1", "screen_theme": "dark",
            "guide_until": "0", "guide_idle": "0", "guide_url": ""}

SCHEMA = """
CREATE TABLE IF NOT EXISTS t(
  id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT, text TEXT, cat TEXT, status TEXT,
  sort_key REAL, words INTEGER, pages TEXT, scene TEXT, created REAL, test INTEGER DEFAULT 0);
CREATE TABLE IF NOT EXISTS settings(k TEXT PRIMARY KEY, v TEXT);
CREATE TABLE IF NOT EXISTS assets(k TEXT PRIMARY KEY, mime TEXT, data BLOB);
CREATE TABLE IF NOT EXISTS reactions(id INTEGER PRIMARY KEY AUTOINCREMENT, kind TEXT, ts REAL, n INTEGER DEFAULT 1);
CREATE TABLE IF NOT EXISTS categories(key TEXT PRIMARY KEY, label TEXT, color TEXT, sort INTEGER, active INTEGER);
CREATE TABLE IF NOT EXISTS engine(
  id INTEGER PRIMARY KEY CHECK(id=1), phase TEXT, live_id INTEGER, page_idx INTEGER,
  t0 REAL, dur REAL, gap_dur REAL, last_name TEXT, scene TEXT, prev_scene TEXT,
  paused_at REAL, last_seen REAL);
CREATE INDEX IF NOT EXISTS t_status ON t(status, sort_key);
INSERT OR IGNORE INTO engine VALUES(1,'idle',NULL,0,0,0,2,'','night','',0,0);
"""


def ensure_db(path):
    """Creates or upgrades the database file. Safe to call from both programs at any time."""
    c = sqlite3.connect(path, timeout=30)
    c.execute("PRAGMA journal_mode=WAL")
    c.executescript(SCHEMA)
    if "test" not in [r[1] for r in c.execute("PRAGMA table_info(t)")]:          # made before the simulator existed
        c.execute("ALTER TABLE t ADD COLUMN test INTEGER DEFAULT 0")
    if "n" not in [r[1] for r in c.execute("PRAGMA table_info(reactions)")]:     # made before batched reactions existed
        c.execute("ALTER TABLE reactions ADD COLUMN n INTEGER DEFAULT 1")
    if not c.execute("SELECT 1 FROM settings WHERE k='pages_v2'").fetchone():      # once: repair parts saved by the older splitting code
        for tid, text, pages in c.execute("SELECT id, text, pages FROM t").fetchall():
            fresh = json.dumps(paginate(text))
            if fresh != pages:
                c.execute("UPDATE t SET pages=? WHERE id=?", (fresh, tid))
        c.execute("INSERT OR IGNORE INTO settings(k,v) VALUES('pages_v2','1')")
    if not c.execute("SELECT 1 FROM settings WHERE k='cats_seeded'").fetchone():
        for i, (k, label, color) in enumerate(DEFAULT_CATS):
            c.execute("INSERT OR IGNORE INTO categories VALUES(?,?,?,?,1)", (k, label, color, i))
        c.execute("INSERT INTO settings(k,v) VALUES('cats_seeded','1')")
    c.commit()
    c.close()
    return True


def read_settings(c):
    d = {**DEFAULTS, **{r[0]: r[1] for r in c.execute("SELECT k,v FROM settings")}}
    return {"gap": float(d["gap"]), "pace": float(d["pace"]),
            "gap_eff": float(d["gap"]) if d["show_thanks"] == "1" else 0.0,      # the pause actually used: none when the thank-you is off
            "auto": d["auto"] == "1", "running": d["running"] == "1",
            "header": d["header"], "show_qr": d["show_qr"] == "1",
            "show_thanks": d["show_thanks"] == "1", "logo_v": d["logo_v"],
            "show_meter": d["show_meter"] == "1", "reactions": d["reactions"] == "1",
            "screen_theme": d["screen_theme"] if d["screen_theme"] in ("dark", "light") else "dark",
            "guide_until": float(d["guide_until"] or 0), "guide_idle": d["guide_idle"] == "1",
            "guide_url": d["guide_url"]}


def words(text):
    return len(text.split())


def is_flagged(text):
    return any(w in re.findall(r"[a-z']+", text.lower()) for w in BLOCKED)


def paginate(text):
    paras = [p.strip() for p in re.split(r"\n+", text) if p.strip()]
    sents = []
    for p in paras:
        for m in re.findall(r"[^.!?]+[.!?]+[\"”’']*\s*|[^.!?]+$", p) or [p]:
            if m.strip():
                sents.append(m.strip())
    pieces = []
    for s in sents:
        w = s.split()
        if len(w) <= 60:
            pieces.append(s)
        else:
            pieces += [" ".join(w[i:i + 40]) for i in range(0, len(w), 40)]
    total = sum(words(s) for s in pieces)
    n = max(1, -(-total // PAGE_WORDS))
    target = -(-total // n)
    pages, cur, cw = [], [], 0
    for s in pieces:
        w = words(s)
        if cur and cw + w > target * 1.15 and len(pages) < n - 1:
            pages.append(" ".join(cur))
            cur, cw = [], 0
        cur.append(s)
        cw += w
    if cur:
        pages.append(" ".join(cur))
    if len(pages) > 1 and words(pages[-1]) < 15:      # avoid a tiny last part: fold it into the one before
        last = pages.pop()
        pages[-1] += " " + last
    return pages or [text]


QUEUE_SUMS = ("SELECT COUNT(*), COALESCE(SUM(words),0), COALESCE(SUM((words + %d) / %d),0) "
              "FROM t WHERE status='queued'" % (PAGE_WORDS - 1, PAGE_WORDS))


def eta_secs(n, total_words, total_parts, pace, gap):
    """Cheap estimate of the time to read n queued testimonies (no per-row work, so it stays fast with thousands waiting)."""
    return total_words / pace + total_parts * 2.2 + n * gap


def queue_estimate(c, tid, pace, gap):
    """(position in line, rough seconds until this testimony is on screen) for a queued testimony."""
    r = c.execute("SELECT sort_key FROM t WHERE id=?", (tid,)).fetchone()
    if not r:
        return 0, 0
    sk = r[0]
    n, w, p = c.execute(QUEUE_SUMS + " AND (sort_key < ? OR (sort_key = ? AND id < ?))", (sk, sk, tid)).fetchone()
    return n + 1, eta_secs(n, w, p, pace, gap)
