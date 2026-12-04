"""A simulated venue: reads accepted orders and writes fills (or cancels) back to the same log,
keyed by the same account, so the account's whole history stays in one ordered sequence.
"""
import argparse
import asyncio
import random
import zlib
from collections import defaultdict
from datetime import timedelta

from apache_iggy import AutoCommit, CommitPolicy, IggyClient, Partitioning, PollingStrategy, PollOptions, SendMessage

from common import DEFAULT_URL, ORDERS, STREAM, load, msg


async def main(a):
    client = IggyClient.from_connection_string(a.url)
    await client.connect()
    opts = PollOptions(count=2000, max_wait=timedelta(seconds=1), commit=CommitPolicy.Auto(AutoCommit(interval=timedelta(milliseconds=500))))
    if a.share == "0/1":
        orders = await client.consumer_group("venue", STREAM, ORDERS, polling_strategy=PollingStrategy.Next(), poll_options=opts)
    else:
        # copy i of k reads partitions p with p % k == i, so each account's orders and sequence stay in one copy
        i, k = map(int, a.share.split("/"))
        orders = await client.consumer("venue", STREAM, ORDERS, partitions=[p for p in range(a.partitions) if p % k == i],
                                       polling_strategy=PollingStrategy.Next(), poll_options=opts)
    out = await client.producer(STREAM, ORDERS)
    seq = defaultdict(lambda: 10**9)          # venue events use their own sequence range per account
    fills = {}   # partition -> fills, flushed every 2 ms so the consume callback never waits on a send

    def on_order(m):
        o = load(m.payload())
        if o["t"] != "accepted":
            return
        seq[o["acct"]] += 1
        kind = "filled" if random.random() < 0.9 else "cancelled"
        fills.setdefault(zlib.crc32(o["acct"].encode()) % a.partitions, []).append(
            SendMessage(msg(acct=o["acct"], seq=seq[o["acct"]], order=o["order"], t=kind,
                            sym=o["sym"], qty=o["qty"], px=o["px"], order_ns=o["ns"])))

    async def flush():
        while True:
            await asyncio.sleep(0.002)
            if fills:
                batch = dict(fills)
                fills.clear()
                await asyncio.gather(*(out.send_with_partitioning(ms, Partitioning.partition_id(n)) for n, ms in batch.items()))

    async with out:
        async def read():
            # iterating costs far less per message than a consume_messages() callback; the iterator ends when the
            # reader has caught up, and the consumer stays usable, so start it again
            while True:
                async for m in orders.iter_messages():
                    on_order(m)

        await asyncio.gather(flush(), read())


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--url", default=DEFAULT_URL)
    p.add_argument("--partitions", type=int, default=16, help="partitions of the orders topic, as oms.py created it")
    p.add_argument("--share", default="0/1", help="copy i/k of k copies, each reading its own partitions")
    asyncio.run(main(p.parse_args()))
