import os

import pytest
import redis

from rstream.consumer import parse
from rstream.events import make_events
from rstream.run import scenario, trim_trap
from rstream.sink import UsageSink

URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")


def _redis_up():
    try:
        return redis.Redis.from_url(URL, socket_connect_timeout=1).ping()
    except redis.RedisError:
        return False


needs_redis = pytest.mark.skipif(not _redis_up(), reason="needs Redis at REDIS_URL")


def test_poison_events_fail_to_parse():
    ev = make_events(10, poison_every=5)
    bad = [e for e in ev if e["units"] == "n/a"]
    assert len(bad) == 2
    import json
    with pytest.raises(ValueError):
        parse({b"body": json.dumps(bad[0]).encode()})


def test_idempotent_sink_ignores_repeats():
    s = UsageSink()
    rows = [{"event_id": "a", "msisdn": "1", "kind": "sms", "units": 1}]
    s.write(rows)
    s.write(rows)
    assert s.count() == (1, 1) and s.attempted == 2


@needs_redis
def test_crash_after_write_is_redelivered_without_duplicates():
    r = scenario(5_000, crash="after_write", poison_every=1_000)
    assert r["missing"] == 0 and r["duplicates"] == 0 and r["pending_left"] == 0
    assert r["dead_lettered"] == 5 and r["redelivered_by_claim"] >= 100


@needs_redis
def test_append_only_sink_duplicates_redelivered_events():
    r = scenario(5_000, crash="after_write", poison_every=0, idempotent=False)
    assert r["duplicates"] == 100 and r["missing"] == 0


@needs_redis
def test_without_recovery_a_crash_loses_events_and_poison_stays_pending():
    r = scenario(5_000, crash="before_write", poison_every=1_000, recover=False)
    assert r["missing"] == 100 and r["dead_lettered"] == 0 and r["pending_left"] == 105


@needs_redis
def test_maxlen_trims_unacked_messages():
    r = trim_trap()
    assert r["claimed_ok"] == 0 and r["reported_deleted"] == 100
