"""Shared settings for the location, dispatch and ETA kit."""
import asyncio
import json
import math
import time

STREAM = "mobility"
PINGS, ORDERS, ASSIGNMENTS, ETA = "pings", "orders", "assignments", "eta"
DEFAULT_URL = "iggy+tcp://iggy:iggy@127.0.0.1:8090?nodelay=true"
QUIC_URL = "iggy+quic://iggy:iggy@127.0.0.1:8080"
CITY = (40.70, -74.02, 40.82, -73.92)   # a box over Manhattan: lat_min, lon_min, lat_max, lon_max
CELL = 0.005                              # ~500 m grid cells for nearest-courier search


def msg(**d) -> bytes:
    d.setdefault("ns", time.time_ns())
    return json.dumps(d, separators=(",", ":")).encode()


def load(b: bytes) -> dict:
    return json.loads(b)


def cell(lat: float, lon: float):
    return (int(lat / CELL), int(lon / CELL))


def km(a_lat, a_lon, b_lat, b_lon) -> float:
    dy, dx = (a_lat - b_lat) * 111.0, (a_lon - b_lon) * 111.0 * math.cos(math.radians(a_lat))
    return math.hypot(dx, dy)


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


async def send(client, producer, msgs, partitioning=None):
    """Sends msgs and waits until they are in. When a leader change leaves a send's outcome unknown,
    resolve_operation() replays that exact send until it settles, so nothing is lost. Only a send the client
    no longer holds is sent again, and that one may arrive twice."""
    from apache_iggy import PendingOperationError, ProducerSendError
    while msgs:
        try:
            if partitioning is None:
                await producer.send(msgs)
            else:
                await producer.send_with_partitioning(msgs, partitioning)
            return
        except (ProducerSendError, PendingOperationError) as err:
            failed = getattr(err, "failed", msgs)
            if err.operation_id is None:   # nothing retained to replay: send the rest again
                msgs = failed
                await asyncio.sleep(0.5)
                continue
            print(f"send outcome unknown, resolving operation {err.operation_id}: {err}", flush=True)
            while True:
                try:
                    await client.resolve_operation(err.operation_id)
                    msgs = failed[getattr(err, "uncertain", len(failed)):]   # the replayed ones are in
                    break
                except PendingOperationError as e:
                    if e.kind == "uncertain":   # still unknown: keep replaying
                        await asyncio.sleep(0.1)
                        continue
                    print(f"operation {err.operation_id} {e.kind}, sending again (may duplicate): {e}", flush=True)
                    msgs = failed
                    break
                except Exception as e:          # rejected: none of it is in
                    print(f"operation {err.operation_id} rejected, sending again: {e}", flush=True)
                    msgs = failed
                    break
