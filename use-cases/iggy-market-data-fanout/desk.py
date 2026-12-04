"""A desk (risk, P&L, pricing, surveillance): one consumer group on the tick topic.

Prints rolling send-to-receive latency every second and counts sequence gaps.
Run several with different --name to see fan-out: every group gets every tick.
Run several with the same --name to split one desk's partitions between them.

The last sequence number of each symbol is kept per partition in state/<name>/p<N>.json,
written every second and on Ctrl-C, so a restarted desk skips redelivered ticks and still
counts holes.
"""
import argparse
import asyncio
import json
import os
import signal
import time
from datetime import timedelta

from apache_iggy import AutoCommit, CommitPolicy, IggyClient, PollingStrategy, PollOptions, ReadError

from common import DEFAULT_URL, STREAM, TOPIC, Window, unpack


async def main(a):
    client = IggyClient.from_connection_string(a.url)
    await client.connect()
    consumer = await client.consumer_group(
        a.name, STREAM, TOPIC,
        polling_strategy=PollingStrategy.Last() if a.from_now else PollingStrategy.Next(),
        poll_options=PollOptions(count=1000, max_wait=timedelta(seconds=1), commit=CommitPolicy.Auto(AutoCommit(interval=timedelta(seconds=1)))),
    )
    gaps, skipped, resets, win = 0, 0, 0, Window()
    folder = os.path.join(a.state_dir, a.name)
    os.makedirs(folder, exist_ok=True)
    parts, dirty = {}, set()  # partition -> {"offset": last offset read, "last": {symbol: last seq}}

    def load(p):
        try:
            with open(os.path.join(folder, f"p{p}.json")) as f:
                st = json.load(f)
            print(f"[{a.name}] partition {p}: state for {len(st['last'])} symbols up to offset {st['offset']}", flush=True)
            return st
        except FileNotFoundError:
            return {"offset": -1, "last": {}}

    def save():
        for p in dirty:
            path = os.path.join(folder, f"p{p}.json")
            with open(path + ".tmp", "w") as f:
                json.dump(parts[p], f)
            os.replace(path + ".tmp", path)
        dirty.clear()

    async def on_tick(m):
        nonlocal gaps, skipped, resets
        sym, seq, sent_ns, _, _ = unpack(m.payload())
        win.add((time.time_ns() - sent_ns) / 1000)
        p, off = m.partition_id(), m.offset()
        st = parts.get(p) or parts.setdefault(p, load(p))
        if off > st["offset"] + 1 and st["last"]:  # another copy read this partition since: its sequences are unknown here
            st["last"] = {}
            resets += 1
        last = st["last"]
        prev = last.get(sym, seq - 1)
        if seq <= prev:      # re-read after a restart (at-least-once): skip the duplicate
            skipped += 1
            return
        if seq > prev + 1:   # a hole in this symbol's sequence
            gaps += 1
        last[sym], st["offset"] = seq, off
        dirty.add(p)
        if win.ready():
            save()
            r = win.flush()
            ok = "PASS" if r["p99"] < a.budget_us else "FAIL"
            print(f"[{a.name}] {r['n']:>7,}/s  p50 {r['p50']:7.0f}µs  p99 {r['p99']:7.0f}µs  "
                  f"p99.9 {r['p999']:7.0f}µs  max {r['max']:7.0f}µs  gaps {gaps}  {ok} (<{a.budget_us:,}µs)"
                  + (f"  skipped {skipped}" if skipped else ""), flush=True)

    async with consumer:
        # iter_messages() hands over a message for a fraction of the CPU of a consume_messages() callback.
        async def read():
            while True:  # an iteration also ends when no message is waiting
                try:
                    async for m in consumer.iter_messages():
                        await on_tick(m)
                except ReadError as err:  # such as during a leader change: the consumer retries by itself
                    print(f"[{a.name}] read error, retrying: {err}", flush=True)
                    await asyncio.sleep(0.1)
                await asyncio.sleep(0.001)

        reader = asyncio.ensure_future(read())
        for sig in (signal.SIGINT, signal.SIGTERM):  # bash starts background jobs with SIGINT ignored
            asyncio.get_running_loop().add_signal_handler(sig, reader.cancel)
        try:
            await reader
        except asyncio.CancelledError:
            pass
    save()
    print(f"[{a.name}] stopped: {gaps} gaps, {skipped} redelivered ticks skipped, "
          f"{resets} partitions taken over from another copy, partitions {sorted(parts)}", flush=True)


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--url", default=DEFAULT_URL)
    p.add_argument("--name", default="risk")
    p.add_argument("--budget-us", type=int, default=5000, help="p99 budget, microseconds")
    p.add_argument("--from-now", action="store_true", help="skip history, start at the live edge")
    p.add_argument("--state-dir", default="state", help="where each desk keeps its per-symbol sequence numbers")
    asyncio.run(main(p.parse_args()))
