"""Shared settings, message format and latency window for the live-event kit."""
import asyncio
import json
import time

STREAM = "live"
EVENTS = "events"          # scores, odds, suspensions, reaction counts: keyed by match
REACTIONS = "reactions"    # raw viewer reactions: keyed by match
DEFAULT_URL = "iggy+tcp://iggy:iggy@127.0.0.1:8090?nodelay=true"


def event(match: str, seq: int, kind: str, **data) -> bytes:
    """One JSON event. seq is per match, so screens can detect gaps and resume after a reconnect."""
    return json.dumps({"m": match, "seq": seq, "t": kind, "ns": time.time_ns(), **data},
                      separators=(",", ":")).encode()


class Window:
    """Rolling one-second latency window, in milliseconds."""

    def __init__(self):
        self.samples, self.start = [], time.monotonic()

    def add(self, ms: float):
        self.samples.append(ms)

    def ready(self) -> bool:
        return time.monotonic() - self.start >= 1.0

    def flush(self) -> dict:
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
