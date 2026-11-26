# redis-streams-pipeline

A small streaming pipeline on Redis Streams for mobile usage events (data sessions, calls, texts). It runs
three workers in a consumer group writing to a SQLite table. The scenarios measure how many events are
lost or duplicated when a worker crashes at different moments, with and without recovery. They also cover
how malformed events end up in a dead-letter stream, and one way Redis can drop data you thought was safe.

## How it works

```
producer ──XADD──▶ usage.events ──XREADGROUP (group "billing")──▶ w0, w1, w2 ──▶ usage table (event_id PK)
                        │                                             │
                        └── unacked > 300 ms: XAUTOCLAIM by another ──┘
                        malformed after 3 deliveries ──▶ usage.events.dlq (with error + source id)
```

- **At-least-once.** A worker writes a batch to the sink and only then sends `XACK`. If it dies in between,
  the messages stay in the pending list.
- **Recovery.** Before reading new messages, each worker runs `XAUTOCLAIM` on messages that have been unacked
  for more than 300 ms, and processes them.
- **Retry limit.** A message that fails to parse isn't acked, so it gets retried. Once its delivery count
  reaches 3, it's copied to `usage.events.dlq` with the error and its original ID, and then acked.
- **Effectively once.** The sink's primary key is `event_id` (`ON CONFLICT DO NOTHING`), so a redelivered
  event can't be counted twice.

## Results (`PYTHONPATH=src python -m rstream`)

50,000 events, 3 workers, a malformed event every 2,500 (20 in total), batches of 100. In the crash cases,
worker `w0` dies after reading 5,000 messages.

| Scenario | Duplicates | Missing | Dead-lettered | Pending at the end |
|---|---|---|---|---|
| no crash | 0 | 0 | 20 | 0 |
| crash after write, before ack | 0 | 0 | 20 | 0 |
| same, but an append-only sink | **100** | 0 | 20 | 0 |
| crash before write | 0 | 0 | 20 | 0 |
| same, without `XAUTOCLAIM` | 0 | **100** | **0** | **120** |

- Acking after the write means a crash causes **redelivery, never loss**: the 100 in-flight messages were
  claimed by the other workers. Redelivery means duplicates, though, and the append-only sink got exactly
  100. The idempotent sink absorbed them.
- Without recovery, a consumer group gives no protection at all. The crashed worker's 100 messages stay
  pending forever and never reach the table. The 20 malformed messages never reach their retry limit either,
  so the dead-letter stream stays empty and they sit in the pending list. A growing pending count is the
  metric to alert on.

**Batch size** (`XREADGROUP COUNT`, no crashes, time to the last write):

| COUNT | 1 | 10 | 100 | 500 |
|---|---|---|---|---|
| events/s | 2,817 | 21,733 | 79,581 | 115,699 |

One message per round trip is about 40× slower than 500.

## The MAXLEN trap

`XADD … MAXLEN ~ 1000` keeps the stream from growing forever. But it trims by **length**, not by whether a
group has acknowledged a message. In `trim_trap()`, a worker reads 100 messages and dies before writing them,
then the producer adds 5,000 more under the same cap. When another worker tries to rescue the 100, `XAUTOCLAIM`
claims **0** and reports **100** IDs as deleted. Those events are gone.

So size the cap well beyond the worst consumer lag you expect, or trim by ID (`XTRIM MINID`) below the
oldest pending message.

## Run

```bash
pip install -r requirements.txt
redis-server --port 6379 &                # or: docker run -p 6379:6379 redis:7
export REDIS_URL=redis://localhost:6379/0
PYTHONPATH=src python -m rstream          # deletes and recreates the demo streams
pytest -q                                 # Redis tests skip when no server is reachable
```

Throughput was measured on a 2-core machine with Redis, the workers and SQLite all on the same host.
