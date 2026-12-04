"""Recomputes the arrival time for every active delivery each time its courier moves, and
measures ping-to-ETA latency: from the courier's phone sending a position to the new ETA
being ready for the customer's map. Every reader (maps, notifications, support tools)
reads the same ETA topic through its own consumer group.
"""
import argparse
import asyncio
import os
import signal
import time
import zlib
from datetime import timedelta

from apache_iggy import AutoCommit, CommitPolicy, IggyClient, Partitioning, PollingStrategy, PollOptions, SendMessage

from common import ASSIGNMENTS, DEFAULT_URL, ETA, PINGS, STREAM, Window, iterate, km, load, msg

SPEED_KMH = 18.0
ETA_PARTITIONS = 8


async def main(a):
    client = IggyClient.from_connection_string(a.url)
    await client.connect()
    assigned = await client.consumer_group(f"eta-assign-{os.getpid()}", STREAM, ASSIGNMENTS,
                                           polling_strategy=PollingStrategy.Timestamp(int((time.time() - 120) * 1e6)),
                                           poll_options=PollOptions(count=2000, max_wait=timedelta(seconds=1)))
    pings = await client.consumer_group("eta", STREAM, PINGS, polling_strategy=PollingStrategy.Last(),
                                        poll_options=PollOptions(count=2000, max_wait=timedelta(seconds=1), commit=CommitPolicy.Auto(AutoCommit(interval=timedelta(seconds=1)))))
    try:
        out = await client.producer(STREAM, ETA, topic_partitions_count=ETA_PARTITIONS)
    except Exception as e:     # a second ETA service started at the same moment created the topic first
        if "already exists" not in str(e):
            raise
        out = await client.producer(STREAM, ETA, topic_partitions_count=ETA_PARTITIONS)
    active, lat = {}, Window()     # courier -> (order, dest_lat, dest_lon, assigned at)
    pending = []                   # ETAs waiting for the next flush: (order, message, ping_ns)

    async def on_assign(m):
        e = load(m.payload())
        if "c" in e:
            active[e["c"]] = (e["order"], e["lat"], e["lon"], time.monotonic())

    async def on_ping(m):
        p = load(m.payload())
        job = active.get(p["c"])
        if not job:
            return
        if time.monotonic() - job[3] > a.trip_s:    # delivered: the dispatcher frees the courier after the same time
            del active[p["c"]]
            return
        eta_s = km(p["lat"], p["lon"], job[1], job[2]) / SPEED_KMH * 3600
        pending.append((job[0], SendMessage(msg(order=job[0], eta_s=round(eta_s), ping_ns=p["ns"])), p["ns"]))

    async def flush():
        # Sending from the ping callback would hold up the next ping for a whole round trip, so ETAs
        # go out every 5 ms, one batch per partition. An order always maps to one partition.
        while not stop.is_set():
            await asyncio.sleep(0.005)
            if not pending:
                continue
            batch = pending[:]
            pending.clear()
            by_part = {}
            for order, m, _ in batch:
                by_part.setdefault(zlib.crc32(order.encode()) % ETA_PARTITIONS, []).append(m)
            await asyncio.gather(*(out.send_with_partitioning(ms, Partitioning.partition_id(n)) for n, ms in by_part.items()))
            now = time.time_ns()
            for _, _, ns in batch:
                lat.add((now - ns) / 1e6)

    async def report():
        while not stop.is_set():
            await asyncio.sleep(1)
            r = lat.flush()
            ok = "PASS" if r["p99"] < a.budget_ms else "FAIL"
            print(f"{r['n']:>6} ETA updates/s  ping-to-ETA p50 {r['p50']:6.1f}ms  p99 {r['p99']:6.1f}ms  p99.9 {r['p999']:6.1f}ms  "
                  f"active deliveries {len(active):,}  {ok} (<{a.budget_ms}ms)", flush=True)

    stop = asyncio.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):   # Ctrl-C stops cleanly, so the group frees its partitions
        asyncio.get_running_loop().add_signal_handler(sig, stop.set)
    async with out, assigned, pings:
        await asyncio.gather(iterate(assigned, on_assign, stop), iterate(pings, on_ping, stop), flush(), report())


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--url", default=DEFAULT_URL)
    p.add_argument("--budget-ms", type=int, default=500)
    p.add_argument("--trip-s", type=float, default=60, help="seconds a delivery lasts, as in dispatcher.py")
    asyncio.run(main(p.parse_args()))
