"""Callers on the phone: each call says something, waits for the agent's answer, then says
the next thing. Prints turn latency (caller stops speaking -> agent's reply ready) and the
orchestration overhead: turn latency minus the model and tool time the agent reported.
That overhead is what the event bus and the services around it cost per turn.
"""
import argparse
import asyncio
import random
import time
from datetime import timedelta

from apache_iggy import AutoCommit, CommitPolicy, IggyClient, Partitioning, PollingStrategy, PollOptions, SendMessage

from common import DEFAULT_URL, SESSION, STREAM, Window, bus, load, msg

LINES = ["where is my order", "can I change the delivery address", "what is my balance", "cancel my last payment"]


async def main(a):
    client = IggyClient.from_connection_string(a.url)
    await client.connect()
    out = await bus(client)
    replies = await client.consumer_group("callers", STREAM, SESSION, polling_strategy=PollingStrategy.Next(),
                                          poll_options=PollOptions(count=1000, max_wait=timedelta(milliseconds=100),
                                                                   commit=CommitPolicy.Auto(AutoCommit(interval=timedelta(seconds=1)))))
    waiting, turn, overhead, hops = {}, Window(), Window(), Window()
    answered, doubles = set(), 0   # a second reply to an answered turn is a double reply

    async def say(call, n):
        waiting[(call, n)] = time.time_ns()
        await out.send_with_partitioning([SendMessage(msg(call=call, turn=n, t="user_said", text=random.choice(LINES)))],
                                         Partitioning.messages_key(call))

    async def on_event(m):
        e = load(m.payload())
        nonlocal doubles
        if e["t"] == "agent_said":
            hops.add((time.time_ns() - e["ns"]) / 1e6)
            if (e["call"], e["turn"]) in answered:
                doubles += 1
        start = waiting.get((e["call"], e["turn"])) if e["t"] == "agent_said" else None
        if start is None or e["ns"] < start:
            return                                        # only replies to this run's turns, each heard once
        del waiting[(e["call"], e["turn"])]
        answered.add((e["call"], e["turn"]))
        ms = (time.time_ns() - start) / 1e6
        turn.add(ms)
        overhead.add(ms - e["work_ms"])
        if e["turn"] < a.turns:
            asyncio.get_running_loop().call_later(random.uniform(0.5, 2.0),
                                                   lambda: asyncio.ensure_future(say(e["call"], e["turn"] + 1)))

    async def start_calls():
        for i in range(a.calls):
            await say(f"call-{i}", 1)
            await asyncio.sleep(a.ramp / a.calls)

    async def report():
        while True:
            await asyncio.sleep(1)
            t, o, h = turn.flush(), overhead.flush(), hops.flush()
            ok = "PASS" if t["p99"] < a.budget_ms else "FAIL"
            print(f"{t['n']:>5} turns/s  turn p50 {t['p50']:6.0f}ms  p99 {t['p99']:6.0f}ms  |  orchestration overhead "
                  f"p50 {o['p50']:5.1f}ms  p99 {o['p99']:5.1f}ms  {ok} (<{a.budget_ms}ms)  |  reply hop p50 {h['p50']:5.1f}ms  p99 {h['p99']:5.1f}ms  double replies {doubles}", flush=True)

    async with out, replies:
        await asyncio.gather(replies.consume_messages(on_event, None), start_calls(), report())


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--url", default=DEFAULT_URL)
    p.add_argument("--calls", type=int, default=500)
    p.add_argument("--turns", type=int, default=20)
    p.add_argument("--ramp", type=float, default=10, help="seconds to start all calls")
    p.add_argument("--budget-ms", type=int, default=800)
    asyncio.run(main(p.parse_args()))
