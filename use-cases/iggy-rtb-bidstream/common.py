"""Shared settings for the real-time bidding kit: topics, campaigns and a latency window."""
import json
import time

STREAM = "rtb"
REQUESTS, BIDS, WINS, IMPRESSIONS, BUDGET = "requests", "bids", "wins", "impressions", "budget"
DEFAULT_URL = "iggy+tcp://iggy:iggy@127.0.0.1:8090?nodelay=true"   # send small requests at once (Nagle off)
CAMPAIGNS = {f"C{i:02d}": {"cpm": 2.0 + i * 0.25, "budget_per_min": 50.0, "cap": 3} for i in range(20)}


def msg(**d) -> bytes:
    d.setdefault("ns", time.time_ns())
    return json.dumps(d, separators=(",", ":")).encode()


def load(b: bytes) -> dict:
    return json.loads(b)


async def consume(consumer, handle):
    """Feeds each message to handle. In 0.10.0, consume_messages() fell behind at a few
    thousand messages a second with CPU to spare; iter_messages() keeps up."""
    async for m in consumer.iter_messages():
        await handle(m)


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
