"""End-to-end scenarios against a real Redis."""
from __future__ import annotations

import os
import threading
import time

import redis

from rstream.consumer import Worker, ensure_group
from rstream.events import DLQ, GROUP, STREAM, make_events, produce
from rstream.sink import UsageSink

REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")


def client() -> redis.Redis:
    return redis.Redis.from_url(REDIS_URL)


def reset(r) -> None:
    r.delete(STREAM, DLQ)


def scenario(n: int = 50_000, workers: int = 3, crash: str | None = "after_write", poison_every: int = 2_500,
             idempotent: bool = True, batch: int = 100, recover: bool = True) -> dict:
    r = client()
    reset(r)
    events = make_events(n, poison_every=poison_every)
    produce(r, events)
    ensure_group(r)
    sink = UsageSink()
    crew = [Worker(f"w{i}", client(), sink, batch=batch, idempotent=idempotent, recover=recover,
                   crash_point=crash or "after_write",
                   crash_after_reads=n // 10 if crash and i == 0 else None) for i in range(workers)]
    t = time.perf_counter()
    threads = [threading.Thread(target=w.run) for w in crew]
    for th in threads:
        th.start()
    for th in threads:
        th.join()
    elapsed = (sink.last_write or time.perf_counter()) - t  # up to the last write, not the idle shutdown wait
    table = "usage" if idempotent else "usage_append"
    rows, distinct = sink.count(table)
    poison = sum(1 for e in events if e["units"] == "n/a")
    group = [g for g in r.xinfo_groups(STREAM) if g["name"].decode() == GROUP][0]
    return {
        "events": n, "poison": poison, "workers": workers, "crash": crash, "recover": recover,
        "idempotent_sink": idempotent, "batch": batch,
        "rows_in_sink": rows, "distinct_events_in_sink": distinct, "duplicates": rows - distinct,
        "missing": (n - poison) - distinct, "dead_lettered": r.xlen(DLQ),
        "pending_left": r.xpending(STREAM, GROUP)["pending"], "lag": group.get("lag"),
        "redelivered_by_claim": sum(w.stats["claimed"] for w in crew), "seconds": round(elapsed, 2),
        "events_per_s": round(n / elapsed),
        "per_worker": {w.name: {k: v for k, v in w.stats.items() if k in ("read", "written", "claimed", "crashed")}
                       for w in crew},
    }


def trim_trap(maxlen: int = 1_000) -> dict:
    """MAXLEN trims by length, not by whether messages were acknowledged.

    A worker reads 100 messages and dies before writing them. The producer keeps going with MAXLEN, so those
    unacked messages are trimmed away. XAUTOCLAIM then reports their IDs as deleted: the events are gone.
    """
    r = client()
    reset(r)
    produce(r, make_events(maxlen), maxlen=maxlen)
    ensure_group(r)
    sink = UsageSink()
    Worker("doomed", client(), sink, crash_after_reads=100, crash_point="before_write").step()
    produce(r, make_events(5 * maxlen, seed=2), maxlen=maxlen)  # traffic continues
    time.sleep(0.4)
    _, claimed, deleted = r.xautoclaim(STREAM, GROUP, "rescuer", min_idle_time=300, start_id="0-0", count=1000)
    return {"stream_length": r.xlen(STREAM), "pending_before_claim": 100, "claimed_ok": len(claimed),
            "reported_deleted": len(deleted)}
