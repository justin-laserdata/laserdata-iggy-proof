"""Velocity features: how many authorizations each card, device and IP made in the last minute.

Reads every authorization, updates sliding one-minute counts, and publishes each changed
count to the features topic keyed by entity, so every scorer keeps a fresh local copy.
Prints authorization-to-feature latency: how long until a transaction is counted.
"""
import argparse
import asyncio
import time
import zlib
from collections import defaultdict, deque
from datetime import timedelta

from apache_iggy import (AutoCommit, CommitPolicy, DirectProducerConfig, Durability, IggyClient, Partitioning, PollingStrategy,
                         PollOptions, SendMessage)

from common import AUTHS, DEFAULT_URL, FEATURES, STREAM, Window, ensure_topic, batches, group_reader, load, msg


async def main(a):
    client = IggyClient.from_connection_string(a.url)
    await client.connect()
    await ensure_topic(client, AUTHS, topic_durability=Durability.REPLICATED)
    auths = await group_reader(client, AUTHS, "features", start=PollingStrategy.Next(),
                               options=PollOptions(count=1000, max_wait=timedelta(seconds=5),
                                                   commit=CommitPolicy.Auto(AutoCommit(interval=timedelta(seconds=1)))))
    out = await client.producer(STREAM, FEATURES, topic_partitions_count=16,
                                mode=DirectProducerConfig(batch_length=256, linger_time=timedelta(0)))
    seen, lat = defaultdict(deque), Window()
    pending, pending_ns, ready = {}, [], asyncio.Event()   # partition -> feature updates, sent as soon as a batch is counted

    async def flush():
        while True:
            await ready.wait()
            ready.clear()
            batch, ns = dict(pending), list(pending_ns)
            pending.clear()
            pending_ns.clear()
            await asyncio.gather(*(out.send_with_partitioning(ms, Partitioning.partition_id(n)) for n, ms in batch.items()))
            done = time.time_ns()
            for x in ns:
                lat.add((done - x) / 1e6)

    def on_auth(m):
        x = load(m.payload())
        now = time.monotonic()
        for kind in ("card", "device", "ip"):
            key = f"{kind}:{x[kind]}"
            q = seen[key]
            q.append(now)
            while q and now - q[0] > 60:
                q.popleft()
            pending.setdefault(zlib.crc32(key.encode()) % 16, []).append(SendMessage(msg(k=key, f=f"{kind}_1m", v=len(q), auth_ns=x["ns"])))
        pending_ns.append(x["ns"])

    async def consume():
        async for polled in batches(auths):
            for m in polled.messages:
                on_auth(m)
            ready.set()
            await asyncio.sleep(0)   # a queued batch is returned without suspending, so let the sends run

    async def report():
        while True:
            await asyncio.sleep(1)
            r = lat.flush()
            print(f"features {r['n']:>6}/s  auth-to-counted p50 {r['p50']:6.2f}ms  p99 {r['p99']:6.2f}ms  p99.9 {r['p999']:6.2f}ms", flush=True)

    async with out:
        await asyncio.gather(flush(), consume(), report())


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--url", default=DEFAULT_URL)
    asyncio.run(main(p.parse_args()))
