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
    elapsed = time.perf_counter() - t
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
