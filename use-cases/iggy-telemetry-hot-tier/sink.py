"""Writes the same events to ClickHouse in batches and measures event-to-queryable time.

In production, Iggy's ClickHouse sink connector does this without code; this file shows the
moving parts and the number that matters: how long until an engineer can query an event.
Uses ClickHouse's HTTP interface (no extra packages). Set --clickhouse '' to write files instead.
"""
import argparse
import asyncio
import json
import signal
import time
import urllib.request
from datetime import timedelta

from apache_iggy import AutoCommit, CommitPolicy, IggyClient, PollOptions, PollingStrategy, ReadError

from common import DEFAULT_URL, EVENTS, STREAM, Window, load

DDL = ("CREATE TABLE IF NOT EXISTS events (ns UInt64, svc String, level String, status UInt16, ms Float32, msg String) "
       "ENGINE = MergeTree ORDER BY (svc, ns)")


def post(url, body: bytes):
    urllib.request.urlopen(urllib.request.Request(url, data=body, method="POST"), timeout=10).read()


async def main(a):
    client = IggyClient.from_connection_string(a.url)
    await client.connect()
    events = await client.consumer_group("clickhouse-sink", STREAM, EVENTS, polling_strategy=PollingStrategy.Next(), poll_options=PollOptions(count=10000, max_wait=timedelta(seconds=1), commit=CommitPolicy.Auto(AutoCommit(interval=timedelta(seconds=1)))))
    if a.clickhouse:
        post(a.clickhouse, DDL.encode())
    batch, fresh, seen = [], Window(), [0]

    async def on_event(m):
        batch.append(load(m.payload()))
        seen[0] += 1

    async def flush():
        while True:
            await asyncio.sleep(a.flush_ms / 1000)
            if not batch:
                continue
            rows, batch[:] = list(batch), []
            body = "\n".join(json.dumps({k: r.get(k) for k in ("ns", "svc", "level", "status", "ms", "msg")}) for r in rows).encode()
            if a.clickhouse:
                while True:   # ClickHouse slow or down: keep this batch and try again rather than lose it
                    try:
                        await asyncio.to_thread(post, a.clickhouse + "?query=INSERT%20INTO%20events%20FORMAT%20JSONEachRow", body)
                        break
                    except Exception as e:
                        print(f"sink  insert failed ({type(e).__name__}), retrying", flush=True)
                        await asyncio.sleep(1)
            else:
                with open(f"events-{int(time.time() // 60)}.jsonl", "ab") as f:
                    f.write(body + b"\n")
            now = time.time_ns()
            for r in rows[:: max(1, len(rows) // 1000)]:
                fresh.add((now - r["ns"]) / 1e6)

    async def report():
        while True:
            await asyncio.sleep(1)
            r = fresh.flush()
            print(f"sink  event-to-queryable p50 {r['p50']:7.1f}ms  p99 {r['p99']:7.1f}ms  (flush every {a.flush_ms} ms)", flush=True)

    # Ctrl-C or SIGTERM ends the read loop at once, also when the shell started this in the background with SIGINT ignored.
    stopping = []
    for sig in (signal.SIGINT, signal.SIGTERM):
        asyncio.get_running_loop().add_signal_handler(sig, lambda: stopping.append(asyncio.ensure_future(events.shutdown())))
    tasks = [asyncio.create_task(flush()), asyncio.create_task(report())]
    try:
        while not stopping:
            try:
                async for m in events.iter_messages():
                    await on_event(m)
            except ReadError as e:
                print(f"sink  read error {e}, retrying", flush=True)
    finally:
        for t in tasks:
            t.cancel()
        await events.shutdown()
        print(f"sink  read {seen[0]:,} events, {len(batch):,} not yet written", flush=True)


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--url", default=DEFAULT_URL)
    p.add_argument("--clickhouse", default="http://localhost:8123/")
    p.add_argument("--flush-ms", type=int, default=500)
    asyncio.run(main(p.parse_args()))
