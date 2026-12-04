"""Shared settings for the fraud and risk features kit."""
import asyncio
import json
import time

STREAM = "payments"
AUTHS, FEATURES, DECISIONS = "auths", "features", "decisions"
RULES = {"device_1m": 20, "ip_1m": 60, "card_1m": 8}   # block when a count in the last minute exceeds these
DEFAULT_URL = "iggy+tcp://iggy:iggy@127.0.0.1:8090?nodelay=true"


async def ensure_topic(client, topic, **kw):
    """Create the stream and topic if missing. features.py and scorer.py start together and can race to create them."""
    for attempt in range(3):
        try:
            return await client.producer(STREAM, topic, topic_partitions_count=16, **kw)
        except Exception:
            if attempt == 2:
                raise


async def group_reader(client, topic, group, **kw):
    """A batch reader in consumer group `group`, created first if missing. Copies start together, so one may lose the race."""
    from apache_iggy import Consumer
    try:
        await client.create_consumer_group(STREAM, topic, group)
    except Exception:
        pass   # already there
    return await client.reader(STREAM, topic, consumer=Consumer.Group(group), **kw)


async def batches(reader):
    """The reader's batches. A ReadError, such as one during a leader change, is logged and reading goes on:
    the reader stays usable and retries by itself."""
    from apache_iggy import ReadError
    while True:
        try:
            async for polled in reader:
                yield polled
            return
        except ReadError as err:
            print(f"read error, retrying: {err}", flush=True)
            await asyncio.sleep(0.1)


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
