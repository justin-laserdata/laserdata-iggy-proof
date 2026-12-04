"""API gateways and inference servers reporting usage: one event per request, keyed by tenant,
with a unique event id. --dup-rate resends a share of events, as client retries do in real
life, so the meter has to cope with duplicates. --burst simulates a tenant's batch job.
"""
import argparse
import asyncio
import random
import time
import uuid
import zlib
from datetime import timedelta

from apache_iggy import DirectProducerConfig, Durability, IggyClient, Partitioning, SendMessage

from common import DEFAULT_URL, STREAM, USAGE, msg


async def main(a):
    client = IggyClient.from_connection_string(a.url)
    await client.connect()
    p = await client.producer(STREAM, USAGE, topic_partitions_count=a.partitions,
                              topic_durability=Durability.PERSISTED if a.persisted else Durability.REPLICATED,
                              mode=DirectProducerConfig(batch_length=500, linger_time=timedelta(0)))
    t0, last, owed, recent = time.monotonic(), time.monotonic(), 0.0, []
    async with p:
        while True:
            t = time.monotonic() - t0
            burst = a.burst if a.burst_at and a.burst_at <= t < a.burst_at + a.burst_for else 1
            by_tenant = {}
            now = time.monotonic()            # send what the elapsed time owes, so slow sends do not lower the rate
            owed += a.rate * burst * (now - last)
            last = now
            n = int(owed)
            owed -= n
            for _ in range(n):
                tenant = "t000" if burst > 1 and random.random() < 0.5 else f"t{random.randrange(a.tenants):03d}"
                ev = dict(id=uuid.uuid4().hex, tenant=tenant, units=random.randint(100, 4000), kind="tokens")
                recent.append(ev)
                by_tenant.setdefault(tenant, []).append(SendMessage(msg(**ev)))
                if random.random() < a.dup_rate and recent:           # a retry of an earlier request
                    d = random.choice(recent[-1000:])
                    by_tenant.setdefault(d["tenant"], []).append(SendMessage(msg(**d)))
            del recent[:-5000]
            by_part = {}  # one send per partition per tick; a tenant always maps to one partition
            for tenant, ms in by_tenant.items():
                by_part.setdefault(zlib.crc32(tenant.encode()) % a.partitions, []).extend(ms)
            await asyncio.gather(*(p.send_with_partitioning(ms, Partitioning.partition_id(n)) for n, ms in by_part.items()))
            await asyncio.sleep(0.01)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--url", default=DEFAULT_URL)
    ap.add_argument("--tenants", type=int, default=500)
    ap.add_argument("--rate", type=int, default=10000, help="usage events per second")
    ap.add_argument("--partitions", type=int, default=16)
    ap.add_argument("--dup-rate", type=float, default=0.01, help="share of events resent as retries")
    ap.add_argument("--burst", type=float, default=1.0, help="multiplier; half the burst goes to tenant t000")
    ap.add_argument("--burst-at", type=float, default=0)
    ap.add_argument("--burst-for", type=float, default=60)
    ap.add_argument("--persisted", action="store_true", help="fsync before acknowledging, as billing often requires")
    asyncio.run(main(ap.parse_args()))
