"""Partition scale test for one Apache Iggy node.

Adds partitions in steps and, at each step, records:
  - how long the create calls took, and how long until every new partition accepts writes,
  - server memory (RSS) and CPU from the server's own stats, idle and under light load,
  - p99 produce latency for a small message sent round-robin across every partition.
Writes one CSV row per step. Steps default to 100, 1K, 5K, 10K, 25K and 50K partitions.
"""
import argparse, asyncio, csv, time, uuid

from apache_iggy import IggyClient, Partitioning, PendingOperationError, SendMessage, TopicOptions


def p99(xs):
    xs = sorted(xs)
    return xs[int(0.99 * (len(xs) - 1))] if xs else float("nan")


async def stats(c):
    s = await c.get_stats()
    return round(s.memory_usage / 2**20, 1), round(s.cpu_usage, 1), s.partitions_count


async def until_writable(pool, stream, new, timeout):
    """Send one message to each new partition until all accept it. 0.10.0 sets new partitions
    up in the background and refuses writes to them as transient until it has. A send whose
    outcome the client could not learn blocks later sends to its partition from that client, so
    its operation is abandoned and the probe sent again; a duplicate probe message does no harm.
    Prints how many partitions are still pending every 30 s."""
    pending = [(name, part) for name, n in new for part in range(n)]
    deadline = time.perf_counter() + timeout
    last_report = time.perf_counter()
    while pending:
        async def probe(c, chunk):
            refused = []
            for name, part in chunk:
                try:
                    await c.send_messages(stream, name, Partitioning.partition_id(part), [SendMessage(b"x" * 64)])
                except PendingOperationError as e:
                    await c.abandon_operation(e.operation_id)
                    refused.append((name, part))
                except Exception as e:
                    if "transiently" not in str(e):
                        raise
                    refused.append((name, part))
            return refused
        chunks = [pending[i::len(pool)] for i in range(len(pool))]
        results = await asyncio.gather(*(probe(c, chunk) for c, chunk in zip(pool, chunks)))
        pending = [p for r in results for p in r]
        if pending and time.perf_counter() - last_report >= 30:
            print(f"{len(pending)} partitions still pending", flush=True)
            last_report = time.perf_counter()
        if pending:
            if time.perf_counter() > deadline:
                raise TimeoutError(f"{len(pending)} partitions still refuse writes after {timeout} s")
            await asyncio.sleep(1)


async def main():
    p = argparse.ArgumentParser()
    p.add_argument("--url", default="iggy+tcp://iggy:iggy@127.0.0.1:8090")
    p.add_argument("--steps", default="100,1000,5000,10000,25000,50000")
    p.add_argument("--per-topic", type=int, default=1000, help="partitions per topic (max 1,000 per create call)")
    p.add_argument("--segment-mib", type=int, default=16, help="segment size for test topics")
    p.add_argument("--sends", type=int, default=5000, help="messages sent per step for the latency sample")
    p.add_argument("--ready-timeout", type=int, default=900, help="seconds to wait for new partitions to accept writes")
    p.add_argument("--connections", type=int, default=32, help="connections used to check new partitions in parallel")
    p.add_argument("--out", default="partitions.csv")
    args = p.parse_args()

    c = IggyClient.from_connection_string(args.url)
    await c.connect()
    pool = [IggyClient.from_connection_string(args.url) for _ in range(args.connections)]
    await asyncio.gather(*(p.connect() for p in pool))
    stream = f"scale-{uuid.uuid4().hex[:6]}"
    await c.create_stream(stream)
    topics, have = [], 0

    with open(args.out, "a", newline="") as f:
        w = csv.writer(f)
        if f.tell() == 0:
            w.writerow(["target", "server_partitions", "create_s", "ready_s", "idle_rss_mib", "idle_cpu_pct",
                        "load_rss_mib", "load_cpu_pct", "produce_p99_ms"])
        for target in [int(s) for s in args.steps.split(",")]:
            t0, first = time.perf_counter(), len(topics)
            while have < target:
                n = min(args.per_topic, target - have)
                name = f"t{len(topics)}"
                await c.create_topic(stream, name, TopicOptions(partitions_count=n, segment_size=args.segment_mib * 2**20))
                topics.append((name, n))
                have += n
            create_s = time.perf_counter() - t0
            await until_writable(pool, stream, topics[first:], args.ready_timeout)
            ready_s = time.perf_counter() - t0
            await asyncio.sleep(30)                      # let the server settle
            idle_rss, idle_cpu, server_parts = await stats(c)

            lat = []
            for i in range(args.sends):
                name, n = topics[i % len(topics)]
                part = i // len(topics) % n
                t = time.perf_counter()
                await c.send_messages(stream, name, Partitioning.partition_id(part), [SendMessage(b"x" * 64)])
                lat.append((time.perf_counter() - t) * 1000)
            load_rss, load_cpu, _ = await stats(c)

            row = [target, server_parts, round(create_s, 1), round(ready_s, 1), idle_rss, idle_cpu, load_rss, load_cpu, round(p99(lat), 2)]
            print(row)
            w.writerow(row)
            f.flush()


if __name__ == "__main__":
    asyncio.run(main())
