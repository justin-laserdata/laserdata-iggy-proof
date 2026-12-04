"""The authorization decision: approve or block each payment using velocity rules, reading
features from a local copy kept fresh from the features topic.

The question that matters is not average latency but how many attack transactions get
approved before the features catch up. Prints decision latency and, during an attack,
how many attempts were approved versus blocked.
"""
import argparse
import asyncio
import os
import time
import zlib
from datetime import timedelta

from apache_iggy import (AutoCommit, CommitPolicy, Durability, IggyClient, Partitioning, PollingStrategy, PollOptions,
                         SendMessage)

from common import AUTHS, DECISIONS, DEFAULT_URL, FEATURES, RULES, STREAM, Window, ensure_topic, batches, group_reader, load, msg


async def main(a):
    client = IggyClient.from_connection_string(a.url)
    await client.connect()
    await ensure_topic(client, AUTHS, topic_durability=Durability.REPLICATED)
    await ensure_topic(client, FEATURES)
    auths = await group_reader(client, AUTHS, "scoring", start=PollingStrategy.Next(),
                               options=PollOptions(count=1000, max_wait=timedelta(seconds=5),
                                                   commit=CommitPolicy.Auto(AutoCommit(interval=timedelta(seconds=1)))))
    feats = await group_reader(client, FEATURES, f"scorer-feats-{os.getpid()}",
                               start=PollingStrategy.Timestamp(int((time.time() - 60) * 1e6)),
                               options=PollOptions(count=1000, max_wait=timedelta(seconds=5)))
    out = await client.producer(STREAM, DECISIONS, topic_partitions_count=16)
    cache, lat, stats = {}, Window(), {"attack_approved": 0, "attack_blocked": 0, "blocked": 0}
    pending, pending_ns, ready = {}, [], asyncio.Event()   # partition -> decisions, sent as soon as a batch is scored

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

    async def read_features():
        async for polled in batches(feats):
            for m in polled.messages:
                f = load(m.payload())
                cache[(f["k"], f["f"])] = f["v"]
            await asyncio.sleep(0)

    async def read_auths():
        async for polled in batches(auths):
            for m in polled.messages:
                on_auth(m)
            ready.set()
            await asyncio.sleep(0)   # a queued batch is returned without suspending, so let the other reader run

    def on_auth(m):
        x = load(m.payload())
        risky = any(cache.get((f"{kind}:{x[kind]}", f"{kind}_1m"), 0) > RULES[f"{kind}_1m"] for kind in ("card", "device", "ip"))
        if x.get("attack"):
            stats["attack_blocked" if risky else "attack_approved"] += 1
        stats["blocked"] += risky
        pending.setdefault(zlib.crc32(x["card"].encode()) % 16, []).append(SendMessage(msg(id=x["id"], ok=not risky)))
        pending_ns.append(x["ns"])

    async def report():
        while True:
            await asyncio.sleep(1)
            r = lat.flush()
            print(f"decisions {r['n']:>6}/s  p50 {r['p50']:6.2f}ms  p99 {r['p99']:6.2f}ms  |  attack approved "
                  f"{stats['attack_approved']}  blocked {stats['attack_blocked']}", flush=True)

    async with out:
        await asyncio.gather(flush(), read_features(), read_auths(), report())


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--url", default=DEFAULT_URL)
    asyncio.run(main(p.parse_args()))
