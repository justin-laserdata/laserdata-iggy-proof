"""Users doing things in an app: opening it, viewing products, adding to cart, buying.

Events are keyed by user, so one user's actions arrive in order. --blast simulates a
campaign send: a burst of app opens and views as millions of notifications land at once.
Run several copies with --shard and --shards to reach a higher rate: each copy sends its share of
--rate for its own users, so one user's events and sequence numbers still come from one copy.
Prints the rate it actually sent each second.
"""
import argparse
import asyncio
import random
import time
import zlib
from datetime import timedelta

from apache_iggy import BackgroundProducerConfig, Durability, IggyClient, IggyError, Partitioning, SendMessage

from common import DEFAULT_URL, EVENTS, STREAM, msg

CATEGORIES = ["shoes", "jackets", "bags", "watches", "phones", "books"]


async def main(a):
    client = IggyClient.from_connection_string(a.url)
    await client.connect()
    for attempt in range(5):  # copies started together race to create the stream and topic; the losers retry
        try:
            p = await client.producer(STREAM, EVENTS, topic_partitions_count=a.partitions, topic_durability=Durability.REPLICATED,
                                      mode=BackgroundProducerConfig(batch_length=1000, linger_time=timedelta(milliseconds=1)))
            break
        except IggyError:
            if attempt == 4:
                raise
            await asyncio.sleep(0.5)
    seq, t0, due = {}, time.monotonic(), time.monotonic()
    owed, sent, second = 0.0, 0, time.monotonic() + 1
    async with p:
        while True:
            t = time.monotonic() - t0
            blast = a.blast if a.blast_at and a.blast_at <= t < a.blast_at + a.blast_for else 1
            by_part = {}  # one send per partition per tick; a user always maps to one partition, so its order holds
            owed += a.rate * blast / 100 / a.shards
            for _ in range(int(owed)):
                u = f"u{random.randrange(a.shard, a.users, a.shards)}"
                kind = random.choices(["open", "view", "add_to_cart", "purchase"], [2, 6, 1.2, 0.4])[0]
                seq[u] = seq.get(u, 0) + 1
                by_part.setdefault(zlib.crc32(u.encode()) % a.partitions, []).append(SendMessage(msg(u=u, seq=seq[u], e=kind, cat=random.choice(CATEGORIES))))
            owed -= int(owed)
            await asyncio.gather(*(p.send_with_partitioning(ms, Partitioning.partition_id(n)) for n, ms in by_part.items()))
            sent += sum(len(ms) for ms in by_part.values())
            if time.monotonic() >= second:
                print(f"sent {sent:>6}/s  target {round(a.rate * blast / a.shards):>6}/s", flush=True)
                sent, second = 0, second + 1
            due += 0.01
            await asyncio.sleep(max(0.0, due - time.monotonic()))


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--url", default=DEFAULT_URL)
    ap.add_argument("--users", type=int, default=50000)
    ap.add_argument("--rate", type=int, default=10000, help="events per second")
    ap.add_argument("--partitions", type=int, default=32)
    ap.add_argument("--blast", type=float, default=1.0, help="multiplier during a campaign send")
    ap.add_argument("--blast-at", type=float, default=0)
    ap.add_argument("--blast-for", type=float, default=120)
    ap.add_argument("--shard", type=int, default=0, help="which copy this is, from 0")
    ap.add_argument("--shards", type=int, default=1, help="how many copies share --rate and the users")
    asyncio.run(main(ap.parse_args()))
