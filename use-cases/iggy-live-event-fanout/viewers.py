"""Simulated screens: K WebSocket clients spread over gateways and matches.

Each prints nothing; together they report event-to-screen latency every second,
plus gaps (a seq skipped) and resumes (reconnects that continued without a gap).
--storm-at drops every connection at once and reconnects: the moment a gateway
restarts or a network blips during a final.
--procs splits the screens over several processes, so one Python process is not
the limit; the parent merges their samples into one line a second.
"""
import argparse
import asyncio
import json
import multiprocessing
import random
import time

from websockets.asyncio.client import connect

from common import Window

win, stats = Window(), {"gaps": 0, "resumes": 0, "dup": 0}
storm = asyncio.Event()


async def close_on_storm(ws):
    await storm.wait()
    await ws.close()


async def screen(gateways, match):
    last = 0
    while True:
        url = f"{random.choice(gateways)}/?match={match}&after={last}"
        try:
            async with connect(url, compression=None) as ws:
                if last:
                    stats["resumes"] += 1
                drop = asyncio.ensure_future(close_on_storm(ws))   # one waiter per connection, not two tasks per message
                try:
                    async for msg in ws:
                        ev = json.loads(msg)
                        if ev["t"] == "reactions":       # live counts carry no sequence
                            continue
                        if ev["seq"] <= last:
                            stats["dup"] += 1
                            continue
                        win.add((time.time_ns() - ev["ns"]) / 1e6)   # after the dup check: replayed events are not late updates
                        if last and ev["seq"] > last + 1:
                            stats["gaps"] += 1
                        last = ev["seq"]
                finally:
                    drop.cancel()
        except Exception:
            await asyncio.sleep(0.2)
        await asyncio.sleep(random.uniform(0, 1.0))   # jittered reconnect, as real apps do


async def report(conn):
    """Each second, hand this process's samples and counters to the parent."""
    while True:
        await asyncio.sleep(1)
        conn.send((win.samples, dict(stats)))
        win.samples = []


async def run(a, screens, conn):
    gateways = [g.rstrip("/") for g in a.gateways.split(",")]
    tasks = [asyncio.ensure_future(screen(gateways, f"M{random.randrange(a.matches):03d}")) for _ in range(screens)]
    tasks.append(asyncio.ensure_future(report(conn)))
    if a.storm_at:
        await asyncio.sleep(a.storm_at)
        storm.set()
        await asyncio.sleep(0.5)
        storm.clear()
    await asyncio.gather(*tasks)


def child(a, screens, conn):
    random.seed()
    asyncio.run(run(a, screens, conn))


def main(a):
    conns = []
    for i in range(a.procs):
        parent_end, child_end = multiprocessing.Pipe(duplex=False)
        n = a.screens // a.procs + (1 if i < a.screens % a.procs else 0)
        multiprocessing.Process(target=child, args=(a, n, child_end), daemon=True).start()
        conns.append(parent_end)
    t0, stormed = time.monotonic(), False
    while True:
        total = {"gaps": 0, "dup": 0, "resumes": 0}
        for c in conns:                              # one window from every process makes one second
            samples, st = c.recv()
            win.samples.extend(samples)
            for k in total:
                total[k] += st[k]
        if a.storm_at and not stormed and time.monotonic() - t0 >= a.storm_at:
            stormed = True
            print("--- storm: every screen disconnects and reconnects ---", flush=True)
        r = win.flush()
        ok = "PASS" if r["n"] and r["p99"] < a.budget_ms else "FAIL"
        print(f"{r['n']:>8,} events/s to screens  p50 {r['p50']:6.1f}ms  p99 {r['p99']:6.1f}ms  "
              f"p99.9 {r['p999']:6.1f}ms  gaps {total['gaps']}  dup {total['dup']}  resumes {total['resumes']}  {ok} (<{a.budget_ms}ms)", flush=True)


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--gateways", default="ws://localhost:8765")
    p.add_argument("--screens", type=int, default=2000)
    p.add_argument("--matches", type=int, default=50)
    p.add_argument("--budget-ms", type=int, default=100)
    p.add_argument("--storm-at", type=float, default=0)
    p.add_argument("--procs", type=int, default=1, help="processes to spread the screens over")
    main(p.parse_args())
