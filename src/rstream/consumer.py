"""Consumer-group worker: at-least-once delivery, crash recovery, retry limit, dead-letter stream."""
from __future__ import annotations

import json
import time
from dataclasses import dataclass, field

import redis

from rstream.events import DLQ, GROUP, STREAM


def ensure_group(r: redis.Redis) -> None:
    try:
        r.xgroup_create(STREAM, GROUP, id="0", mkstream=True)
    except redis.ResponseError as e:
        if "BUSYGROUP" not in str(e):
            raise


def parse(fields: dict) -> dict:
    e = json.loads(fields[b"body"])
    e["units"] = int(e["units"])  # malformed values raise here
    return e


@dataclass
class Worker:
    name: str
    r: redis.Redis
    sink: object
    batch: int = 100
    max_deliveries: int = 3
    min_idle_ms: int = 300           # how long a message sits unacked before another worker may take it
    crash_after_reads: int | None = None   # simulate dying once this many messages have been read
    crash_point: str = "after_write"        # "before_write": lost from memory; "after_write": written, not acked
    recover: bool = True                   # use XAUTOCLAIM to take over other workers' unacked messages
    idempotent: bool = True
    stats: dict = field(default_factory=lambda: {"read": 0, "written": 0, "acked": 0, "claimed": 0,
                                                  "failed": 0, "dead_lettered": 0})

    def _deliveries(self, msg_id) -> int:
        info = self.r.xpending_range(STREAM, GROUP, min=msg_id, max=msg_id, count=1)
        return info[0]["times_delivered"] if info else 1

    def handle(self, messages: list) -> bool:
        """Process one batch. Returns False if the worker 'crashed'."""
        good, ack = [], []
        for msg_id, fields in messages:
            self.stats["read"] += 1
            try:
                good.append(parse(fields))
                ack.append(msg_id)
            except (ValueError, KeyError) as exc:
                self.stats["failed"] += 1
                if self._deliveries(msg_id) >= self.max_deliveries:
                    self.r.xadd(DLQ, {"body": fields[b"body"], "error": repr(exc), "source_id": msg_id,
                                      "consumer": self.name})
                    ack.append(msg_id)
                    self.stats["dead_lettered"] += 1
                # otherwise leave it pending: it will be claimed and retried after min_idle_ms
        crashing = self.crash_after_reads is not None and self.stats["read"] >= self.crash_after_reads
        if crashing and self.crash_point == "before_write":
            return False  # read, never written, never acked: only redelivery can save these
        if good:
            self.sink.write(good, idempotent=self.idempotent)
            self.stats["written"] += len(good)
        if crashing:
            return False  # written to the sink, died before XACK: these will be delivered again
        if ack:
            self.r.xack(STREAM, GROUP, *ack)
            self.stats["acked"] += len(ack)
        return True

    def step(self) -> tuple[bool, int]:
        # 1) take over messages another worker read but never acked (crashed, or a failed retry)
        claimed = []
        if self.recover:
            _, claimed, _ = self.r.xautoclaim(STREAM, GROUP, self.name, min_idle_time=self.min_idle_ms,
                                              start_id="0-0", count=self.batch)
        if claimed:
            self.stats["claimed"] += len(claimed)
            return self.handle(claimed), len(claimed)
        # 2) then new messages
        resp = self.r.xreadgroup(GROUP, self.name, {STREAM: ">"}, count=self.batch, block=100)
        msgs = resp[0][1] if resp else []
        return (self.handle(msgs) if msgs else True), len(msgs)

    def run(self, stop_when_idle_s: float = 1.5) -> dict:
        idle_since = None
        while True:
            alive, n = self.step()
            if not alive:
                self.stats["crashed"] = True
                return self.stats
            if n:
                idle_since = None
            else:
                idle_since = idle_since or time.monotonic()
                waited = time.monotonic() - idle_since
                if waited > stop_when_idle_s and (not self.recover or not self.r.xpending(STREAM, GROUP)["pending"]):
                    return self.stats
