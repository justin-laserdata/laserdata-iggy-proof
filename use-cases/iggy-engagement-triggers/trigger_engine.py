"""Turns behaviour into actions, per user, as events arrive.

Two kinds of trigger:
  in-session  three views of one category within 60 s -> an offer while the user is still in the app.
              Measured from the third view to the trigger: this is the number users feel.
  timer       add to cart with no purchase within --cart-s seconds -> a reminder.
              Measured as lateness: how long after it was due the reminder actually fired.
Run several engines in the same group to share users; state per user lives in one engine
because events are keyed by user.
"""
import argparse
import asyncio
import heapq
import signal
import time
import zlib
from collections import defaultdict, deque
from datetime import timedelta

from apache_iggy import AutoCommit, CommitPolicy, IggyClient, Partitioning, PollingStrategy, PollOptions, SendMessage

from common import DEFAULT_URL, EVENTS, STREAM, TRIGGERS, Window, load, msg


async def main(a):
    client = IggyClient.from_connection_string(a.url)
    await client.connect()
    events = await client.consumer_group("triggers", STREAM, EVENTS, polling_strategy=PollingStrategy.Next(),
                                         poll_options=PollOptions(count=2000, max_wait=timedelta(milliseconds=100),
                                                                  commit=CommitPolicy.Auto(AutoCommit(interval=timedelta(seconds=1)))))
    out = await client.producer(STREAM, TRIGGERS, topic_partitions_count=16)
    views, carts, last_seq, timers = defaultdict(deque), {}, {}, []
    in_session, lateness = Window(), Window()
    pending = {}   # partition -> triggers, flushed every 2 ms

    def fire(user, kind, seq, **d):
        # The id comes from the event that caused the trigger, so a trigger fired again after a restart
        # or a rebalance gets the same id and the sender skips it.
        pending.setdefault(zlib.crc32(user.encode()) % 16, []).append(SendMessage(msg(id=f"{user}-{kind}-{seq}", u=user, kind=kind, **d)))

    async def send_pending():
        batch = dict(pending)
        pending.clear()
        await asyncio.gather(*(out.send_with_partitioning(ms, Partitioning.partition_id(k)) for k, ms in batch.items()))

    async def flush():
        while not stop.is_set():
            await asyncio.sleep(0.002)
            if pending:
                await send_pending()

    def on_event(m):
        e = load(m.payload())
        u = e["u"]
        if e["seq"] <= last_seq.get(u, 0):
            return                                    # redelivered after a restart: already handled
        last_seq[u] = e["seq"]
        now = time.monotonic()
        if e["e"] == "view":
            q = views[(u, e["cat"])]
            q.append(now)
            while q and now - q[0] > 60:
                q.popleft()
            if len(q) == 3:
                fire(u, "offer", e["seq"], cat=e["cat"])
                in_session.add((time.time_ns() - e["ns"]) / 1e6)
        elif e["e"] == "add_to_cart":
            carts[u] = now + a.cart_s
            heapq.heappush(timers, (carts[u], u, e["seq"]))
        elif e["e"] == "purchase":
            carts.pop(u, None)

    async def tick():
        while True:
            await asyncio.sleep(0.01)
            now = time.monotonic()
            while timers and timers[0][0] <= now:
                due, u, seq = heapq.heappop(timers)
                if carts.get(u) == due:                 # still in the cart, not bought since
                    del carts[u]
                    fire(u, "cart_reminder", seq)
                    lateness.add((now - due) * 1000)

    async def report():
        while True:
            await asyncio.sleep(1)
            s, l = in_session.flush(), lateness.flush()
            ok = "PASS" if s["p99"] < a.budget_ms else "FAIL"
            print(f"in-session offers {s['n']:>5}/s  event-to-trigger p50 {s['p50']:6.1f}ms  p99 {s['p99']:6.1f}ms  "
                  f"| cart reminders {l['n']:>5}/s  late by p99 {l['p99']:6.1f}ms  {ok} (<{a.budget_ms}ms)", flush=True)

    async def consume():
        # An async iterator reads several times faster than consume_messages() with a callback per message.
        # It does not give way to other tasks while messages are queued, so yield every 200 messages to let
        # the timers fire and the triggers flush.
        n = 0
        async for m in events.iter_messages():
            on_event(m)
            n += 1
            if n % 200 == 0:
                await asyncio.sleep(0)

    # Background jobs of a script start with SIGINT ignored, so handle it here: Ctrl-C or SIGTERM stores the
    # consumer's offsets, sends the last triggers and exits.
    stop = asyncio.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        asyncio.get_running_loop().add_signal_handler(sig, stop.set)
    async with out:
        helpers = [asyncio.create_task(c) for c in (tick(), report())]
        sending = asyncio.create_task(flush())
        run = asyncio.create_task(consume())
        await asyncio.wait([run, asyncio.create_task(stop.wait())], return_when=asyncio.FIRST_COMPLETED)
        stop.set()
        await asyncio.wait_for(events.shutdown(), 5)
        for t in helpers:
            t.cancel()
        await sending
        if pending:
            await send_pending()
        await run


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--url", default=DEFAULT_URL)
    p.add_argument("--cart-s", type=float, default=30, help="reminder delay after add-to-cart without purchase")
    p.add_argument("--budget-ms", type=int, default=1000)
    asyncio.run(main(p.parse_args()))
