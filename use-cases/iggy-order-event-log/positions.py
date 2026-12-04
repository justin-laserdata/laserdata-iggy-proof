"""Positions and buying power, rebuilt purely from the order log.

On start it replays the log from the first retained event, at full speed, and reports how
long the rebuild took; then it follows live, reporting fill-to-position latency. Risk,
surveillance and statements can each do the same through their own consumer groups.

Ctrl-C prints a checkpoint: the last offset applied on each partition and a checksum of every
position at that point. Start again with --verify FILE (a file holding that line) and it prints
the checksum of the rebuilt positions at the same offsets, and whether it matches.
--share i/k runs copy i of k, reading partitions p with p % k == i; every event of an account is
on one partition, so each account's positions live in exactly one copy.
"""
import argparse
import asyncio
import os
import signal
import time
import zlib
from collections import defaultdict
from datetime import timedelta

from apache_iggy import IggyClient, PollingStrategy, PollOptions

from common import DEFAULT_URL, ORDERS, STREAM, Window, load


def checksum(pos):
    return sum(zlib.crc32(f"{acct}/{sym}".encode()) * q for (acct, sym), q in pos.items()) % (1 << 64)


async def main(a):
    client = IggyClient.from_connection_string(a.url)
    await client.connect()
    opts = PollOptions(count=10000, max_wait=timedelta(seconds=1))
    if a.share == "0/1":
        log = await client.consumer_group(f"positions-{os.getpid()}", STREAM, ORDERS, polling_strategy=PollingStrategy.Next(),
                                          poll_options=opts)
    else:
        i, k = map(int, a.share.split("/"))
        log = await client.consumer(f"positions-{os.getpid()}", STREAM, ORDERS, partitions=[p for p in range(a.partitions) if p % k == i],
                                    polling_strategy=PollingStrategy.Next(), poll_options=opts)
    # positions per partition, so the rebuilt state can be checked at the pre-crash offsets partition by partition
    pos, last, n, lat, t0, live = defaultdict(lambda: defaultdict(int)), {}, 0, Window(), time.monotonic(), False
    target, done = {}, {}
    if a.verify:
        line = open(a.verify).read().split("checkpoint", 1)[1].split()
        target = {int(p): int(o) for p, o in (x.split(":") for x in line[line.index("offsets") + 1].split(","))}
        want = int(line[line.index("checksum") + 1])
        for p in [p for p, o in target.items() if o < 0]:
            done[p] = (0, 0)

    def check(p):
        if p in target and p not in done and last[p] >= target[p]:
            done[p] = (checksum(pos[p]), len(pos[p]))
            if len(done) == len(target):
                got = sum(c for c, _ in done.values()) % (1 << 64)
                print(f"verify: {sum(c for _, c in done.values()):,} positions at the pre-crash offsets, checksum {got} "
                      f"{'MATCH' if got == want else 'MISMATCH, expected ' + str(want)}", flush=True)

    def on_event(m):
        nonlocal n, live
        e, p = load(m.payload()), m.partition_id()
        n += 1
        last[p] = m.offset()
        if e["t"] == "filled":
            pos[p][(e["acct"], e["sym"])] += e["qty"]
            age = (time.time_ns() - e["ns"]) / 1e6
            if not live and age < 100:
                live = True
                print(f"rebuilt {sum(len(v) for v in pos.values()):,} positions from {n:,} events in {time.monotonic() - t0:.2f}s; "
                      f"now following live", flush=True)
            if live:
                lat.add(age)
        check(p)

    async def report():
        while True:
            await asyncio.sleep(1)
            if live:
                r = lat.flush()
                print(f"positions  fill-to-position p50 {r['p50']:6.2f}ms  p99 {r['p99']:6.2f}ms  accounts with positions "
                      f"{len({k[0] for v in pos.values() for k in v}):,}", flush=True)

    def stop():
        # runs between callbacks, so every position reflects exactly the events up to these offsets
        offs = ",".join(f"{p}:{last.get(p, -1)}" for p in range(a.partitions))
        print(f"checkpoint offsets {offs} positions {sum(len(v) for v in pos.values())} checksum "
              f"{sum(checksum(v) for v in pos.values()) % (1 << 64)}", flush=True)
        os._exit(0)

    asyncio.get_running_loop().add_signal_handler(signal.SIGINT, stop)
    async def read():
        # iterating costs far less per message than a consume_messages() callback; the iterator ends when the
        # reader has caught up, and the consumer stays usable, so start it again
        while True:
            async for m in log.iter_messages():
                on_event(m)

    await asyncio.gather(read(), report())


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--url", default=DEFAULT_URL)
    p.add_argument("--partitions", type=int, default=16, help="partitions of the orders topic, as oms.py created it")
    p.add_argument("--share", default="0/1", help="copy i/k of k copies, each reading its own partitions")
    p.add_argument("--verify", help="file holding the checkpoint line a stopped copy printed")
    asyncio.run(main(p.parse_args()))
