"""Usage events from a mobile network: data sessions, calls and texts, keyed by subscriber."""
from __future__ import annotations

import json
import random

STREAM = "usage.events"
DLQ = "usage.events.dlq"
GROUP = "billing"


def make_events(n: int, seed: int = 1, poison_every: int = 0) -> list[dict]:
    rng = random.Random(seed)
    out = []
    for i in range(n):
        kind = rng.choice(["data", "data", "call", "sms"])
        e = {"event_id": f"ev-{i:07d}", "msisdn": f"1215{rng.randint(1000000, 9999999)}", "kind": kind,
             "units": rng.randint(1, 500) if kind == "data" else rng.randint(1, 60) if kind == "call" else 1}
        if poison_every and i % poison_every == poison_every - 1:
            e["units"] = "n/a"  # a malformed record that will fail every time it's processed
        out.append(e)
    return out


def produce(r, events: list[dict], maxlen: int | None = None, batch: int = 500) -> None:
    """XADD in pipelined batches. MAXLEN ~ caps the stream so it can't grow forever."""
    for i in range(0, len(events), batch):
        pipe = r.pipeline(transaction=False)
        for e in events[i:i + batch]:
            pipe.xadd(STREAM, {"body": json.dumps(e)}, maxlen=maxlen, approximate=True)
        pipe.execute()
