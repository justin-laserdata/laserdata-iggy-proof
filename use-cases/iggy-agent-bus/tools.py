"""Tool workers: pick up tool calls from the bus, do the work, post the result.

Any number of workers share the tool calls through one consumer group. --tool-ms simulates
an API or database call.
"""
import argparse
import asyncio
import random
import time
from datetime import timedelta

from apache_iggy import AutoCommit, CommitPolicy, IggyClient, Partitioning, PollingStrategy, PollOptions, ReadError, SendMessage

from common import DEFAULT_URL, SESSION, STREAM, Window, bus, load, msg


async def main(a):
    client = IggyClient.from_connection_string(a.url)
    await client.connect()
    out = await bus(client)
    calls = await client.consumer_group("tools", STREAM, SESSION, polling_strategy=PollingStrategy.Next(),
                                        poll_options=PollOptions(count=1000, max_wait=timedelta(milliseconds=100),
                                                                 commit=CommitPolicy.Auto(AutoCommit(interval=timedelta(milliseconds=500)))))

    async def handle(e):
        if e["t"] != "tool_call":
            return
        t0 = time.monotonic()
        await asyncio.sleep(random.uniform(0.5, 1.5) * a.tool_ms / 1000)
        took = (time.monotonic() - t0) * 1000   # time actually spent
        await out.send_with_partitioning([SendMessage(msg(call=e["call"], turn=e["turn"], t="tool_result", ok=True, tool_ms=took))],
                                         Partitioning.messages_key(e["call"]))

    hops = Window()

    async def on_event(m):
        e = load(m.payload())
        if e["t"] == "tool_call":
            hops.add((time.time_ns() - e["ns"]) / 1e6)
        asyncio.ensure_future(handle(e))   # model and tool time must not block other calls

    async def read():
        while True:
            try:
                async for m in calls.iter_messages():
                    await on_event(m)
            except ReadError as err:   # the consumer retries by itself; log it and read on
                print(f"[tools] read error: {err}", flush=True)

    async def report():   # per-second delivery time of the events this service reads: send to receive, through Iggy
        while True:
            await asyncio.sleep(1)
            h = hops.flush()
            print(f"[tools] {h['n']:>5} events/s  hop p50 {h['p50']:6.1f}ms  p99 {h['p99']:6.1f}ms  max {h['max']:6.1f}ms", flush=True)

    async with out, calls:
        await asyncio.gather(read(), report())


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--url", default=DEFAULT_URL)
    p.add_argument("--tool-ms", type=float, default=40)
    asyncio.run(main(p.parse_args()))
