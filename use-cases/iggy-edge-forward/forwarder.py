"""Store and forward: reads the gateway's local Iggy and sends each reading to the cloud Iggy,
keyed by device. A reading's offset is committed on the gateway only after the cloud has
acknowledged it, so an outage leaves the backlog safely on the gateway's disk, and the
forwarder catches up in order when the link returns. Prints forwarded/s and how far behind
real time the cloud is.
"""
import argparse
import asyncio
import time
import zlib
from datetime import timedelta

from apache_iggy import CommitPolicy, Durability, IggyClient, Partitioning, PollingStrategy, PollOptions, SendMessage

from common import CLOUD_URL, EDGE_URL, READINGS, STREAM, Window, load


async def main(a):
    edge, cloud = IggyClient.from_connection_string(a.edge), IggyClient.from_connection_string(a.cloud)
    await edge.connect()
    await cloud.connect()
    out = await cloud.producer(STREAM, READINGS, topic_partitions_count=16, topic_durability=Durability.REPLICATED)
    local = await edge.consumer_group("forwarder", STREAM, READINGS, polling_strategy=PollingStrategy.Next(),
                                      poll_options=PollOptions(count=a.batch, max_wait=timedelta(seconds=1), commit=CommitPolicy.Manual()))
    behind, retries = Window(), 0
    buf, room = [], asyncio.Event()   # readings read from the gateway, not yet acknowledged by the cloud
    room.set()

    async def on_reading(m):
        buf.append((m.payload(), m.checkpoint()))
        if len(buf) >= a.batch * 4:   # hold reading until the cloud catches up, so the backlog stays on the gateway's disk
            room.clear()
            await room.wait()

    async def flush():
        nonlocal retries
        while True:
            if not buf:
                await asyncio.sleep(0.005)
                continue
            batch = buf[:a.batch * 4]
            del buf[:len(batch)]
            by_part, last = {}, {}
            for payload, cp in batch:
                r = load(payload)
                by_part.setdefault(zlib.crc32(r["dev"].encode()) % 16, []).append(SendMessage(payload))
                last[cp.partition_id] = cp   # each device reads from one gateway partition, in order
                behind.add((time.time_ns() - r["ns"]) / 1e9)
            wait = 0.2
            while True:                                   # hold the batch until the cloud has all of it
                try:
                    await asyncio.gather(*(out.send_with_partitioning(ms, Partitioning.partition_id(n)) for n, ms in by_part.items()))
                    break
                except Exception:
                    retries += 1
                    await asyncio.sleep(wait)
                    wait = min(wait * 2, 5.0)
            for cp in last.values():                      # commit on the gateway only after the cloud acknowledged
                await local.commit(cp)
            room.set()

    async def report():
        while True:
            await asyncio.sleep(1)
            b = behind.flush()
            state = "catching up" if b["max"] > 2 else "live"
            print(f"forwarded {b['n']:>6}/s  cloud is behind by p50 {b['p50']:7.2f}s  max {b['max']:7.2f}s  "
                  f"send retries {retries}  [{state}]", flush=True)

    stop = asyncio.Event()
    async with out:
        await asyncio.gather(local.consume_messages(on_reading, stop), flush(), report())


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--edge", default=EDGE_URL)
    p.add_argument("--cloud", default=CLOUD_URL)
    p.add_argument("--batch", type=int, default=1000)
    asyncio.run(main(p.parse_args()))
