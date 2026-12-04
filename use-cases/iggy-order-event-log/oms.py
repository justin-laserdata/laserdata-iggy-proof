"""Order management: accepts orders from clients, runs a pre-trade risk check, and writes each
order event to the log before telling the client it is accepted. The log is the order book's
write-ahead record, so the time to write it is time the trader waits.

Prints order-acknowledgement latency (order received -> written and acknowledged by the log),
which is the number a broker's customers feel. --persisted waits for disk as well as replicas.
"""
import argparse
import asyncio
import random
import time
import zlib
from collections import defaultdict
from datetime import timedelta

from apache_iggy import DirectProducerConfig, Durability, IggyClient, Partitioning, SendMessage

from common import DEFAULT_URL, ORDERS, STREAM, Window, msg

SYMBOLS = ["AAPL", "NVDA", "MSFT", "AMZN", "TSLA", "META", "SPY", "QQQ"]


async def main(a):
    client = IggyClient.from_connection_string(a.url)
    await client.connect()
    log = await client.producer(STREAM, ORDERS, topic_partitions_count=a.partitions,
                                topic_durability=Durability.PERSISTED if a.persisted else Durability.REPLICATED,
                                mode=DirectProducerConfig(batch_length=1, linger_time=timedelta(0)))
    seq, exposure, ack = defaultdict(int), defaultdict(float), Window()
    t0, due, n, owed = time.monotonic(), time.monotonic(), 0, 0.0
    # --share i/k: copy i of k takes the accounts on partitions p with p % k == i and a k-th of the rate,
    # so each account's risk limit and sequence live in exactly one copy
    i, k = map(int, a.share.split("/"))
    accounts = [f"acct{j}" for j in range(a.accounts) if zlib.crc32(f"acct{j}".encode()) % a.partitions % k == i]

    waiting, writers = {}, set()   # account -> its events still to write, while one of its writes is in flight

    def submit():
        nonlocal n
        n += 1
        acct = random.choice(accounts)
        sym, qty, px = random.choice(SYMBOLS), random.randint(1, 200), round(random.uniform(50, 900), 2)
        received = time.time_ns()
        ok = exposure[acct] + qty * px < a.limit                     # pre-trade risk check
        if ok:
            exposure[acct] += qty * px
        seq[acct] += 1
        ev = msg(acct=acct, seq=seq[acct], order=f"o{n}" if k == 1 else f"o{i}-{n}", t="accepted" if ok else "rejected", sym=sym, qty=qty, px=px)
        if acct in waiting:
            waiting[acct].append((ev, received))
        else:
            waiting[acct] = [(ev, received)]
            w = asyncio.create_task(write(acct))
            writers.add(w)
            w.add_done_callback(writers.discard)

    async def write(acct):
        # one write at a time per account keeps its events in order; different accounts write in parallel,
        # so the order clock never waits for an acknowledgement
        # partition by the same crc32 the venue uses for its fills, so an account's history stays on one partition
        p = zlib.crc32(acct.encode()) % a.partitions
        while waiting[acct]:
            ev, received = waiting[acct].pop(0)
            await log.send_with_partitioning([SendMessage(ev)], Partitioning.partition_id(p))
            ack.add((time.time_ns() - received) / 1e6)              # written before the client hears back
        del waiting[acct]

    async with log:
        while True:
            t = time.monotonic() - t0
            rate = a.rate / k * (a.burst if a.open_at and a.open_at <= t < a.open_at + 60 else 1)
            owed += rate / 1000
            for _ in range(int(owed)):
                submit()
            owed -= int(owed)
            due += 0.001
            await asyncio.sleep(max(0.0, due - time.monotonic()))
            if ack.ready():
                r = ack.flush()
                ok = "PASS" if r["p99"] < a.budget_ms else "FAIL"
                print(f"{r['n']:>6} orders/s  order ack p50 {r['p50']:6.2f}ms  p99 {r['p99']:6.2f}ms  p99.9 {r['p999']:6.2f}ms  "
                      f"{'persisted' if a.persisted else 'replicated'}  {ok} (<{a.budget_ms}ms)", flush=True)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--url", default=DEFAULT_URL)
    ap.add_argument("--rate", type=int, default=2000, help="orders per second")
    ap.add_argument("--accounts", type=int, default=50000)
    ap.add_argument("--partitions", type=int, default=16)
    ap.add_argument("--limit", type=float, default=250000, help="max open exposure per account")
    ap.add_argument("--persisted", action="store_true")
    ap.add_argument("--burst", type=float, default=1.0, help="multiplier for the first minute after --open-at")
    ap.add_argument("--open-at", type=float, default=0)
    ap.add_argument("--budget-ms", type=float, default=5)
    ap.add_argument("--share", default="0/1", help="copy i/k of k copies, each taking its own accounts and a k-th of the rate")
    asyncio.run(main(ap.parse_args()))
