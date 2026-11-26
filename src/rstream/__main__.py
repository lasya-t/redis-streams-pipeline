"""python -m rstream   (uses REDIS_URL; deletes the demo streams first)"""
from rstream.run import scenario, trim_trap

KEYS = ["duplicates", "missing", "dead_lettered", "pending_left", "redelivered_by_claim", "events_per_s"]


def main() -> None:
    print("== 50,000 events, 3 workers, a malformed event every 2,500 (20 in total), batch 100")
    cases = [
        ("no crash", dict(crash=None)),
        ("crash after write, before ack", dict(crash="after_write")),
        ("  same, append-only sink", dict(crash="after_write", idempotent=False)),
        ("crash before write", dict(crash="before_write")),
        ("  same, no XAUTOCLAIM recovery", dict(crash="before_write", recover=False)),
    ]
    for name, kw in cases:
        r = scenario(50_000, **kw)
        print(f"{name:34s}", {k: r[k] for k in KEYS})
    print("\n== batch size (no crash, no malformed events)")
    for b in (1, 10, 100, 500):
        r = scenario(50_000, crash=None, poison_every=0, batch=b)
        print(f"XREADGROUP COUNT {b:<4d} {r['events_per_s']:>6} events/s")
    print("\n== MAXLEN trimming while messages are unacked", trim_trap())


if __name__ == "__main__":
    main()
