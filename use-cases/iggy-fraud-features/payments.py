"""Payment authorizations arriving from merchants and apps.

Each authorization carries card, device and IP. --attack-at starts a card-testing attack:
one device and IP trying many stolen cards with small amounts, fast. Attack transactions
are marked only so the scorer can count how many it let through; the rules never see the mark.
"""
import argparse
import asyncio
import random
import time
import zlib
from datetime import timedelta

from apache_iggy import DirectProducerConfig, Durability, IggyClient, Partitioning, SendMessage

from common import AUTHS, DEFAULT_URL, STREAM, msg


async def main(a):
    client = IggyClient.from_connection_string(a.url)
    await client.connect()
    p = await client.producer(STREAM, AUTHS, topic_partitions_count=a.partitions, topic_durability=Durability.REPLICATED,
                              mode=DirectProducerConfig(batch_length=256, linger_time=timedelta(0)))
    t0, due, n = time.monotonic(), time.monotonic(), 0
    normal_sent = attack_sent = 0   # counts are due by elapsed time, so a slow tick catches up instead of lowering the rate
    async with p:
        while True:
            t = time.monotonic() - t0
            attack = a.attack_at and a.attack_at <= t < a.attack_at + a.attack_for
            batch = []
            for _ in range(int(t * a.tps) - normal_sent):
                normal_sent += 1
                n += 1
                batch.append(dict(id=f"a{n}", card=f"c{random.randrange(a.cards)}", device=f"d{random.randrange(a.cards)}",
                                  ip=f"ip{random.randrange(a.cards // 3)}", amount=round(random.lognormvariate(3.5, 1), 2)))
            if attack:
                for _ in range(int((t - a.attack_at) * a.attack_rate) - attack_sent):
                    attack_sent += 1
                    n += 1
                    batch.append(dict(id=f"a{n}", card=f"stolen{random.randrange(10**6)}", device="d-attacker", ip="ip-attacker",
                                      amount=round(random.uniform(0.5, 2), 2), attack=True))
            # One send per partition per tick, in parallel, so the rate is not capped by one round trip per message.
            by_part = {}
            for b in batch:
                by_part.setdefault(zlib.crc32(b["card"].encode()) % a.partitions, []).append(SendMessage(msg(**b)))
            await asyncio.gather(*(p.send_with_partitioning(ms, Partitioning.partition_id(n)) for n, ms in by_part.items()))
            due += 0.001
            await asyncio.sleep(max(0.0, due - time.monotonic()))


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--url", default=DEFAULT_URL)
    ap.add_argument("--tps", type=int, default=2000, help="normal authorizations per second")
    ap.add_argument("--cards", type=int, default=300000)
    ap.add_argument("--partitions", type=int, default=16)
    ap.add_argument("--attack-at", type=float, default=0)
    ap.add_argument("--attack-for", type=float, default=30)
    ap.add_argument("--attack-rate", type=int, default=200, help="attack attempts per second")
    asyncio.run(main(ap.parse_args()))
