"""Replays the last N minutes of authorizations through candidate thresholds, so a rule
change can be tested on real traffic before it ships. Reads by timestamp, at full speed.
"""
import argparse
import asyncio
import os
import time
from collections import defaultdict, deque
from datetime import timedelta

from apache_iggy import IggyClient, PollingStrategy, PollOptions

from common import AUTHS, DEFAULT_URL, STREAM, batches, group_reader, load


async def main(a):
    client = IggyClient.from_connection_string(a.url)
    await client.connect()
    replay = await group_reader(client, AUTHS, f"backtest-{os.getpid()}",
                                start=PollingStrategy.Timestamp(int((time.time() - a.minutes * 60) * 1e6)),
                                options=PollOptions(count=1000, max_wait=timedelta(milliseconds=500)))
    seen, idle, t0 = defaultdict(deque), [time.monotonic()], time.monotonic()
    res = {th: {"blocked": 0, "attack_caught": 0, "attack_total": 0, "good_blocked": 0} for th in a.device_thresholds}
    n = 0

    def on_auth(m):
        nonlocal n
        x = load(m.payload())
        n += 1
        t = x["ns"] / 1e9
        q = seen[x["device"]]
        q.append(t)
        while q and t - q[0] > 60:
            q.popleft()
        for th, r in res.items():
            hit = len(q) > th
            r["blocked"] += hit
            if x.get("attack"):
                r["attack_total"] += 1
                r["attack_caught"] += hit
            elif hit:
                r["good_blocked"] += 1

    async def consume():
        async for polled in batches(replay):
            for m in polled.messages:
                on_auth(m)
            idle[0] = time.monotonic()

    async def until_idle():
        # Stop 2 s after the last batch, but give the first read up to 30 s to arrive.
        while time.monotonic() - idle[0] < (30 if n == 0 else 2):
            await asyncio.sleep(0.5)

    task = asyncio.create_task(consume())
    await until_idle()
    task.cancel()
    print(f"replayed {n:,} authorizations from the last {a.minutes} min in {time.monotonic() - t0 - 2:.1f}s")
    for th, r in res.items():
        print(f"device_1m > {th:>3}: attack caught {r['attack_caught']}/{r['attack_total']}  good payments blocked {r['good_blocked']}")


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--url", default=DEFAULT_URL)
    p.add_argument("--minutes", type=int, default=10)
    p.add_argument("--device-thresholds", type=int, nargs="+", default=[5, 10, 20, 40])
    asyncio.run(main(p.parse_args()))
