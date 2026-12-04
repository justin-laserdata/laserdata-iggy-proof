"""Evaluates alert rules on the stream itself, before anything is indexed.

Rule: error rate above 5% over the last 10 s for a service, with at least 50 requests.
Prints ingest lag (event emitted -> seen by the alerter) every second, and when the
incident fires, the time from the first failing request to the alert.
"""
import argparse
import asyncio
import signal
import time
from collections import defaultdict, deque
from datetime import timedelta

from apache_iggy import CommitPolicy, IggyClient, Partitioning, PollOptions, PollingStrategy, ReadError, SendMessage

from common import ALERTS, DEFAULT_URL, EVENTS, STREAM, Window, load, msg


async def main(a):
    client = IggyClient.from_connection_string(a.url)
    await client.connect()
    # Start at the live edge on every start: read from now and store no offsets, so a restart never resumes old ones.
    start_ns = time.time_ns()
    events = await client.consumer_group("alerting", STREAM, EVENTS, polling_strategy=PollingStrategy.Timestamp(start_ns // 1000), poll_options=PollOptions(count=5000, max_wait=timedelta(seconds=1), commit=CommitPolicy.Manual()))
    out = await client.producer(STREAM, ALERTS)
    win = defaultdict(deque)          # service -> (time, is_error) over the last 10 s
    errs = defaultdict(int)           # service -> errors in win[service], kept as events enter and leave
    firing, lag, incident_ns = set(), Window(), None
    seen = [0, 0]                     # events read, and those emitted after this alerter started

    async def on_event(m):
        nonlocal incident_ns
        e = load(m.payload())
        seen[0] += 1
        seen[1] += e["ns"] >= start_ns
        lag.add((time.time_ns() - e["ns"]) / 1e6)
        if e.get("incident_start"):
            incident_ns = e["ns"]
        now, s = time.monotonic(), e["svc"]
        q = win[s]
        bad = e["status"] >= 500
        q.append((now, bad))
        errs[s] += bad
        while q and now - q[0][0] > 10:
            errs[s] -= q.popleft()[1]
        errors = errs[s]
        if len(q) >= 50 and errors / len(q) > 0.05 and s not in firing:
            firing.add(s)
            await out.send_with_partitioning([SendMessage(msg(svc=s, rule="error_rate>5%/10s", rate=round(errors / len(q), 3)))],
                                             Partitioning.messages_key(s))
            took = f"{(time.time_ns() - incident_ns) / 1e9:.2f}s after the first failing request" if incident_ns else ""
            print(f"ALERT {s} error rate {errors / len(q):.0%} {took}", flush=True)
        elif s in firing and errors / max(1, len(q)) < 0.01:
            firing.discard(s)

    async def report():
        while True:
            await asyncio.sleep(1)
            r = lag.flush()
            print(f"{r['n']:>8,} events/s  ingest-to-alerter p50 {r['p50']:6.1f}ms  p99 {r['p99']:6.1f}ms  "
                  f"p99.9 {r['p999']:6.1f}ms  firing {len(firing)}", flush=True)

    # Ctrl-C or SIGTERM ends the read loop at once, also when the shell started this in the background with SIGINT ignored.
    stopping = []
    for sig in (signal.SIGINT, signal.SIGTERM):
        asyncio.get_running_loop().add_signal_handler(sig, lambda: stopping.append(asyncio.ensure_future(events.shutdown())))
    reporter = asyncio.create_task(report())
    try:
        async with out:
            while not stopping:
                try:
                    async for m in events.iter_messages():
                        await on_event(m)
                except ReadError as e:
                    print(f"read error {e}, retrying", flush=True)
    finally:
        reporter.cancel()
        await events.shutdown()
        print(f"alerter read {seen[0]:,} events, {seen[1]:,} of them emitted after its start at ns {start_ns}", flush=True)


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--url", default=DEFAULT_URL)
    asyncio.run(main(p.parse_args()))
