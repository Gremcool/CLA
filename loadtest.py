"""
Pretends to be many phones at once: each one loads the page settings, sends a testimony and then taps reactions.

    python loadtest.py https://your-app.up.railway.app 4000                 # 4000 phones, all within 2 seconds
    python loadtest.py http://localhost:8080 4000 --spread 10               # spread over 10 seconds
    python loadtest.py https://your-app.up.railway.app 4000 --key SECRET    # flag them as simulated

With --key (the same value as the LOADTEST_KEY setting on the server) the messages are marked as simulated,
so "Remove simulated" in the admin page clears them afterwards. Without it they are real testimonies.
Needs:  pip install aiohttp
"""
import argparse
import asyncio
import random
import statistics
import time

import aiohttp

TEXTS = [
    "God healed my mother after months in the hospital and the whole family is rejoicing today.",
    "I lost my job in March and this week a new one came through, exactly when the rent was due.",
    "After seven years of waiting, my wife and I welcomed our baby girl on Tuesday. Every prayer was heard.",
    "We were travelling at night when a tyre burst and the car stopped inches from the barrier. Nobody was hurt.",
    "I passed my final exams after failing twice. I almost gave up, but this church kept praying for me.",
    "I was promoted this month after six years in the same position. Thank you, Lord, for opening that door.",
]


async def phone(i, client, base, spread, react_batches, headers, out):
    await asyncio.sleep(random.random() * spread)
    did = f"load-{i}-{random.randrange(10**9)}"
    try:
        async with client.get(base + "/api/config") as r:
            await r.read()
    except Exception:
        out["config_fail"] += 1
    body = {"did": did, "rid": f"{did}-r", "name": f"Phone {i}", "text": f"[Test {i + 1}] " + random.choice(TEXTS), "cat": "healing"}
    t0 = time.time()
    ok = False
    for attempt in range(5):                       # same retry behaviour as the real phone page
        try:
            async with client.post(base + "/api/submit", json=body, headers=headers) as r:
                data = await r.json(content_type=None)
                if r.status == 200 and data.get("ok"):
                    ok = True
                    break
                if r.status not in (502, 503, 504):
                    out["errors"][r.status] = out["errors"].get(r.status, 0) + 1
                    break
        except Exception as ex:
            out["errors"][type(ex).__name__] = out["errors"].get(type(ex).__name__, 0) + 1
        await asyncio.sleep(0.7 + random.random() * 2.8)
        out["retries"] += 1
    out["latency"].append(time.time() - t0)
    out["saved" if ok else "failed"] += 1
    for _ in range(react_batches):
        await asyncio.sleep(1.0 + random.random() * 0.4)
        try:
            async with client.post(base + "/api/react", json={"did": did, "counts": {"clap": random.randint(1, 5), "love": random.randint(0, 3)}}) as r:
                await r.read()
                out["react_ok" if r.status == 200 else "react_fail"] += 1
        except Exception:
            out["react_fail"] += 1


async def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("base")
    ap.add_argument("phones", type=int, nargs="?", default=1000)
    ap.add_argument("--spread", type=float, default=2.0, help="seconds over which the phones press Send")
    ap.add_argument("--reactions", type=int, default=5, help="reaction batches each phone sends")
    ap.add_argument("--key", default="", help="LOADTEST_KEY of the server, to flag the messages as simulated")
    a = ap.parse_args()
    out = {"latency": [], "saved": 0, "failed": 0, "retries": 0, "errors": {}, "react_ok": 0, "react_fail": 0, "config_fail": 0}
    headers = {"X-Loadtest": a.key} if a.key else {}
    connector = aiohttp.TCPConnector(limit=a.phones + 50)
    async with aiohttp.ClientSession(connector=connector, timeout=aiohttp.ClientTimeout(total=120, connect=60)) as client:
        t0 = time.time()
        await asyncio.gather(*[phone(i, client, a.base.rstrip("/"), a.spread, a.reactions, headers, out) for i in range(a.phones)])
        total = time.time() - t0
    lat = sorted(out["latency"])
    q = lambda p: lat[min(len(lat) - 1, int(len(lat) * p))] if lat else 0
    print(f"{a.phones} phones, {a.spread:.0f}s spread, finished in {total:.1f}s")
    print(f"  testimonies saved: {out['saved']}   failed: {out['failed']}   retries used: {out['retries']}   errors: {out['errors'] or 'none'}")
    print(f"  time to be saved:  median {statistics.median(lat) * 1000:.0f} ms   p95 {q(.95) * 1000:.0f} ms   p99 {q(.99) * 1000:.0f} ms   max {lat[-1] * 1000:.0f} ms")
    print(f"  reaction requests: {out['react_ok']} ok, {out['react_fail']} failed   (settings requests failed: {out['config_fail']})")


if __name__ == "__main__":
    asyncio.run(main())
