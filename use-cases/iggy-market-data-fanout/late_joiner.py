"""A desk that joins late: replays from N seconds ago, checks for gaps, then goes live.

Run several with the same --group to split the replay between them; each reads whole partitions.
Each prints its progress every second and one "caught up" line when it reaches the live edge.
"""
import argparse
import asyncio
import os
import signal
import time
from datetime import timedelta

from apache_iggy import IggyClient, PollingStrategy, PollOptions, ReadError

from common import DEFAULT_URL, STREAM, TOPIC, unpack


async def main(a):
    client = IggyClient.from_connection_string(a.url)
    await client.connect()
    since_us = int((time.time() - a.since) * 1_000_000)
    consumer = await client.consumer_group(
        a.group or f"late-{os.getpid()}", STREAM, TOPIC,
        polling_strategy=PollingStrategy.Timestamp(since_us),
        poll_options=PollOptions(count=5000, max_wait=timedelta(seconds=1)),
    )
    parts, gaps, resets, n, t0 = {}, 0, 0, 0, time.monotonic()
    caught_up, behind_ns, tick = False, 0, [t0, 0]  # tick: start of this second, ticks in it

    async def on_tick(m):
        nonlocal gaps, resets, n, caught_up, behind_ns
        sym, seq, sent_ns, _, _ = unpack(m.payload())
        p, off = m.partition_id(), m.offset()
        st = parts.setdefault(p, [-1, {}])  # last offset read, {symbol: last seq}
        if st[0] >= 0 and off > st[0] + 1:  # another copy read this partition since: its sequences are unknown here
            st[1] = {}
            resets += 1
        st[0], last = off, st[1]
        prev = last.get(sym, seq - 1)
        if seq <= prev:      # re-read after a restart (at-least-once): skip the duplicate
            return
        if seq > prev + 1:   # a hole in this symbol's sequence
            gaps += 1
        last[sym], n, tick[1] = seq, n + 1, tick[1] + 1
        behind_ns = time.time_ns() - sent_ns
        now = time.monotonic()
        if not caught_up and behind_ns < 50_000_000:  # within 50 ms of now: caught up
            caught_up, dt = True, now - t0
            print(f"caught up: replayed {n:,} ticks from the last {a.since}s in {dt:.2f}s "
                  f"({n / dt:,.0f} ticks/s), {symbols()} symbols in partitions {sorted(parts)}, {gaps} gaps", flush=True)
        if now - tick[0] >= 1.0:
            print(f"[late] {now - t0:6.1f}s  {tick[1] / (now - tick[0]):>7,.0f}/s  replayed {n:,}  "
                  f"{behind_ns / 1e9:6.2f}s behind  {symbols()} symbols  gaps {gaps}  resets {resets}"
                  + ("  live" if caught_up else ""), flush=True)
            tick[:] = [now, 0]

    def symbols():
        return sum(len(st[1]) for st in parts.values())

    async with consumer:
        # iter_messages() hands over a message for a fraction of the CPU of a consume_messages() callback.
        async def read():
            while True:  # an iteration also ends when no message is waiting
                try:
                    async for m in consumer.iter_messages():
                        await on_tick(m)
                except ReadError as err:  # such as during a leader change: the consumer retries by itself
                    print(f"read error, retrying: {err}", flush=True)
                    await asyncio.sleep(0.1)
                await asyncio.sleep(0.001)

        reader = asyncio.ensure_future(read())
        for sig in (signal.SIGINT, signal.SIGTERM):  # bash starts background jobs with SIGINT ignored
            asyncio.get_running_loop().add_signal_handler(sig, reader.cancel)
        try:
            await reader
        except asyncio.CancelledError:
            pass
    print(f"stopped: {n:,} ticks, {symbols()} symbols in partitions {sorted(parts)}, {gaps} gaps, "
          f"{resets} partitions taken over from another copy, caught up {caught_up}", flush=True)


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--url", default=DEFAULT_URL)
    p.add_argument("--since", type=int, default=300, help="seconds of history to replay")
    p.add_argument("--group", help="consumer group; give copies the same one to split the replay")
    asyncio.run(main(p.parse_args()))
