"""Synthetic exchange feed: N symbols, steady rate, optional market-open burst.

Ticks for one symbol always land on the same partition (keyed by bucket), so
per-symbol order and gap detection hold. Each tick carries its send time.
Run several copies with --shard i --shards N to split the symbols, and the rate, between them:
each symbol has exactly one sender, so its sequence numbers stay in order.
"""
import argparse
import asyncio
import random
import time
import zlib
from datetime import timedelta

from apache_iggy import DirectProducerConfig, Durability, IggyClient, Partitioning, SendMessage

from common import DEFAULT_URL, STREAM, TOPIC, pack


async def main(a):
    client = IggyClient.from_connection_string(a.url)
    await client.connect()
    producer = await client.producer(
        STREAM, TOPIC,
        mode=DirectProducerConfig(batch_length=1000, linger_time=timedelta(0)),
        topic_partitions_count=a.partitions,
        topic_durability=Durability.REPLICATED if a.durability == "replicated" else Durability.PERSISTED,
    )
    if a.create_only:  # the producer above created the stream and topic
        return
    bucket = {s: zlib.crc32(s.encode()) % a.partitions for s in (f"SYM{i:04d}" for i in range(a.symbols))}
    symbols = [s for s, b in bucket.items() if b % a.shards == a.shard]
    seq = {s: 0 for s in symbols}
    mid = {s: random.uniform(100, 3000) for s in symbols}
    started, sent = time.monotonic(), 0
    last, owed, second, sec_sent = started, 0.0, started, 0
    async with producer:
        while a.seconds == 0 or time.monotonic() - started < a.seconds:
            now = time.monotonic()
            t = now - started
            rate = a.rate / a.shards * (a.burst if a.burst_at <= t < a.burst_at + a.burst_for else 1)
            owed, last = owed + rate * (now - last), now  # pace by schedule: a slow loop sends more per pass
            n = min(int(owed), max(1, int(rate / 20)))
            if n == 0:
                await asyncio.sleep(0.0005)
                continue
            owed -= n
            batches = {}
            for _ in range(n):
                s = random.choice(symbols)
                seq[s] += 1
                mid[s] *= 1 + random.gauss(0, 0.0002)
                batches.setdefault(bucket[s], []).append(
                    SendMessage(pack(s, seq[s], mid[s] - 0.05, mid[s] + 0.05, a.size)))
            await asyncio.gather(*(producer.send_with_partitioning(msgs, Partitioning.partition_id(b))
                                   for b, msgs in batches.items()))
            sent, sec_sent = sent + n, sec_sent + n
            if now - second >= 1.0:
                print(f"[feed {a.shard}/{a.shards}] {sec_sent / (now - second):>9,.0f}/s sent  target {rate:,.0f}/s  "
                      f"total {sent:,}", flush=True)
                second, sec_sent = now, 0
            await asyncio.sleep(0)
    print(f"sent {sent:,} ticks", flush=True)


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--url", default=DEFAULT_URL)
    p.add_argument("--symbols", type=int, default=500)
    p.add_argument("--partitions", type=int, default=16)
    p.add_argument("--rate", type=int, default=20_000, help="ticks per second")
    p.add_argument("--size", type=int, default=128, help="bytes per tick (48 minimum)")
    p.add_argument("--seconds", type=int, default=0, help="0 = run forever")
    p.add_argument("--burst", type=float, default=1.0, help="rate multiplier during the burst")
    p.add_argument("--burst-at", type=float, default=30.0)
    p.add_argument("--burst-for", type=float, default=60.0)
    p.add_argument("--durability", choices=["replicated", "persisted"], default="replicated")
    p.add_argument("--shard", type=int, default=0, help="this copy sends the symbols whose partition %% shards == shard")
    p.add_argument("--shards", type=int, default=1, help="copies of the feed; each sends rate / shards")
    p.add_argument("--create-only", action="store_true", help="create the stream and topic, then exit")
    asyncio.run(main(p.parse_args()))
