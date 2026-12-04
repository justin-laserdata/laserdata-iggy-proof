"""The agent: hears the caller, decides, calls a tool through the bus, and answers.

Each turn crosses the log four times: user_said -> agent, tool_call -> tool worker,
tool_result -> agent, agent_said -> caller. --llm-ms simulates the model's time to first
token. Run several agents in the same group; calls are keyed, so a call's turns stay
with one agent. After a crash, the agent resumes from its committed offset and the
session log tells it exactly where each call was: the agent's own tool calls and answers
are in the same log, so a step that was already done is not done again.
"""
import argparse
import asyncio
import random
import signal
import time
from datetime import timedelta

from apache_iggy import AutoCommit, CommitPolicy, IggyClient, Partitioning, PollingStrategy, PollOptions, ReadError, SendMessage

from common import DEFAULT_URL, SESSION, STREAM, Window, bus, load, msg

DONE_BY = {"user_said": "tool_call", "tool_result": "agent_said"}   # input -> the output that answers it


async def main(a):
    client = IggyClient.from_connection_string(a.url)
    await client.connect()
    out = await bus(client)
    events = await client.consumer_group("agents", STREAM, SESSION, polling_strategy=PollingStrategy.Next(),
                                         poll_options=PollOptions(count=1000, max_wait=timedelta(milliseconds=100),
                                                                  commit=CommitPolicy.Auto(AutoCommit(interval=timedelta(milliseconds=500)))))
    started, hops = {}, Window()   # (call, turn) -> model ms spent so far
    start_ns = time.time_ns()
    done = set()           # (call, turn, output) already in the log or already sent
    pending = {}           # (call, turn, input) -> (event, partition): read before this agent caught up
    live, last_read = set(), {}   # partitions read up to this agent's start; last read time per partition
    inflight = set()
    skipped = 0

    async def emit(e):
        await out.send_with_partitioning([SendMessage(msg(**e))], Partitioning.messages_key(e["call"]))

    async def handle(e):
        call, turn = e["call"], e["turn"]
        if (call, turn, DONE_BY[e["t"]]) in done:
            return
        done.add((call, turn, DONE_BY[e["t"]]))
        if e["t"] == "user_said":
            t0 = time.monotonic()
            await asyncio.sleep(random.uniform(0.6, 1.4) * a.llm_ms / 1000)   # model decides to call a tool
            started[(call, turn)] = (time.monotonic() - t0) * 1000   # time actually spent, so loop lag is not counted as overhead
            await emit({"call": call, "turn": turn, "t": "tool_call", "tool": "lookup_order"})
        else:
            spent = started.pop((call, turn), 0.0)   # 0 when the tool call was made before a restart
            t0 = time.monotonic()
            await asyncio.sleep(random.uniform(0.6, 1.4) * a.llm_ms / 1000)   # model writes the answer
            llm = (time.monotonic() - t0) * 1000
            await emit({"call": call, "turn": turn, "t": "agent_said", "text": "Your order arrives tomorrow.",
                        "work_ms": spent + llm + e["tool_ms"]})

    def spawn(e):   # model and tool time must not block other calls
        t = asyncio.ensure_future(handle(e))
        inflight.add(t)
        t.add_done_callback(inflight.discard)

    def on_event(m):
        nonlocal skipped
        e, p = load(m.payload()), m.partition_id
        last_read[p] = time.monotonic()
        if e["ns"] >= start_ns:
            live.add(p)
        if e["t"] in ("tool_call", "agent_said"):   # a step done, possibly by the agent before a restart
            done.add((e["call"], e["turn"], e["t"]))
            inp = "user_said" if e["t"] == "tool_call" else "tool_result"
            if pending.pop((e["call"], e["turn"], inp), None) is not None:
                skipped += 1
            return
        if e["t"] not in DONE_BY:
            return
        hops.add((time.time_ns() - e["ns"]) / 1e6)
        if p in live:
            spawn(e)
        else:   # replayed after a restart: wait until this partition is read up to now, in case the step was done
            pending[(e["call"], e["turn"], e["t"])] = (e, p)

    async def resolve():   # act on replayed inputs whose answer never appeared in the log
        while True:
            await asyncio.sleep(0.05)
            now = time.monotonic()
            for k, (e, p) in list(pending.items()):
                if p in live or now - last_read.get(p, now) > 1.0:
                    del pending[k]
                    spawn(e)

    async def read():
        while True:
            try:
                async for m in events.iter_messages():
                    on_event(m)
            except ReadError as err:   # the consumer retries by itself; log it and read on
                print(f"[agent] read error: {err}", flush=True)

    async def report():   # per-second delivery time of the events this service reads: send to receive, through Iggy
        while True:
            await asyncio.sleep(1)
            h = hops.flush()
            print(f"[agent] {h['n']:>5} events/s  hop p50 {h['p50']:6.1f}ms  p99 {h['p99']:6.1f}ms  max {h['max']:6.1f}ms"
                  f"  replayed steps skipped {skipped}", flush=True)

    # Ctrl-C finishes the turns in flight, then stores the offsets and leaves the group, so a new
    # agent takes the calls at once. The handler also works where SIGINT starts ignored, as in a
    # background job of a script.
    stop = asyncio.Event()
    for s in (signal.SIGINT, signal.SIGTERM):
        asyncio.get_running_loop().add_signal_handler(s, stop.set)
    async with out, events:
        tasks = [asyncio.ensure_future(f()) for f in (read, resolve, report)]
        await stop.wait()
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await asyncio.gather(*list(inflight), return_exceptions=True)
    print(f"[agent] stopped: {len(pending)} replayed steps not acted on, {skipped} skipped", flush=True)


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--url", default=DEFAULT_URL)
    p.add_argument("--llm-ms", type=float, default=150, help="simulated model time per step")
    asyncio.run(main(p.parse_args()))
