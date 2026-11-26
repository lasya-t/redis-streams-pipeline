"""The downstream table. Writes are keyed by event_id, so delivering the same event twice changes nothing."""
from __future__ import annotations

import sqlite3
import threading
import time


class UsageSink:
    def __init__(self, path: str = ":memory:"):
        self.db = sqlite3.connect(path, check_same_thread=False)
        self.lock = threading.Lock()
        self.db.execute("""CREATE TABLE IF NOT EXISTS usage (event_id TEXT PRIMARY KEY, msisdn TEXT, kind TEXT,
                           units INTEGER)""")
        self.attempted = 0  # every write call, including repeats
        self.last_write = None

    def write(self, rows: list[dict], idempotent: bool = True) -> int:
        sql = ("INSERT INTO usage VALUES (:event_id, :msisdn, :kind, :units) ON CONFLICT(event_id) DO NOTHING"
               if idempotent else "INSERT INTO usage_append VALUES (:event_id, :msisdn, :kind, :units)")
        with self.lock:
            if not idempotent:
                self.db.execute("CREATE TABLE IF NOT EXISTS usage_append (event_id TEXT, msisdn TEXT, kind TEXT, "
                                "units INTEGER)")
            self.attempted += len(rows)
            cur = self.db.executemany(sql, rows)
            self.db.commit()
            self.last_write = time.perf_counter()
            return cur.rowcount

    def count(self, table: str = "usage") -> tuple[int, int]:
        with self.lock:
            return self.db.execute(f"SELECT count(*), count(DISTINCT event_id) FROM {table}").fetchone()
