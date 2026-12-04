"""Shared settings for the engagement events and real-time triggers kit."""
import json
import time

STREAM = "engagement"
EVENTS, TRIGGERS = "events", "triggers"
DEFAULT_URL = "iggy+tcp://iggy:iggy@127.0.0.1:8090?nodelay=true"


def msg(**d) -> bytes:
    d.setdefault("ns", time.time_ns())
    return json.dumps(d, separators=(",", ":")).encode()


def load(b: bytes) -> dict:
    return json.loads(b)


class Window:
    def __init__(self):
        self.samples, self.start = [], time.monotonic()

    def add(self, v):
        self.samples.append(v)

    def ready(self):
        return time.monotonic() - self.start >= 1.0

    def flush(self):
        s = sorted(self.samples) or [0.0]
        pick = lambda q: s[min(len(s) - 1, int(q * len(s)))]
        out = {"n": len(self.samples), "p50": pick(0.5), "p99": pick(0.99), "p999": pick(0.999), "max": s[-1]}
        self.samples, self.start = [], time.monotonic()
        return out


async def iterate(consumer, handle, stop=None):
    """Feeds each message to handle, as consumer.consume_messages(handle, stop) does. In 0.10.0 that
    callback reader hands every message across threads and waits for it, which caps it at about
    10,000 messages a second with the CPU mostly idle; iter_messages() runs in the event loop.
    When stop is set, the message being handled finishes first."""
    import asyncio
    from apache_iggy import ReadError
    busy = False

    async def run():
        nonlocal busy
        while not (stop and stop.is_set()):
            try:
                async for m in consumer.iter_messages():
                    busy = True
                    await handle(m)
                    busy = False
                    if stop and stop.is_set():
                        return
            except ReadError as err:   # the consumer retries by itself; log it and read on
                busy = False
                print(f"read error: {err}", flush=True)

    if stop is None:
        await run()
        return
    task = asyncio.ensure_future(run())
    waiter = asyncio.ensure_future(stop.wait())
    await asyncio.wait({task, waiter}, return_when=asyncio.FIRST_COMPLETED)
    if not task.done() and not busy:
        task.cancel()                  # parked waiting for messages
    waiter.cancel()
    await asyncio.gather(task, waiter, return_exceptions=True)
