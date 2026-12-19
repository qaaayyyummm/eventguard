"""State stores: in-memory (tests, single process) and SQLite (survives restarts)."""
from __future__ import annotations

import json
import sqlite3
import threading
from typing import Any, Dict, List, Optional, Tuple

from .models import Event

DONE, PENDING, DEAD = "done", "pending", "dead"


class MemoryStore:
    def __init__(self) -> None:
        self._keys: Dict[str, Tuple[str, float]] = {}
        self._seq: Dict[str, int] = {}
        self._dead: Dict[int, Dict[str, Any]] = {}
        self._next_dead = 1
        self._lock = threading.RLock()

    def claim(self, key: str, now: float, lease: float) -> bool:
        """True if the caller may process `key`. A stale pending claim (crashed worker) can be retaken."""
        with self._lock:
            cur = self._keys.get(key)
            if cur is not None:
                state, ts = cur
                if state != PENDING or now - ts < lease:
                    return False
            self._keys[key] = (PENDING, now)
            return True

    def complete(self, key: str, now: float) -> None:
        with self._lock:
            self._keys[key] = (DONE, now)

    def mark_dead(self, key: str, now: float) -> None:
        with self._lock:
            self._keys[key] = (DEAD, now)

    def purge(self, before: float) -> int:
        with self._lock:
            old = [k for k, (s, ts) in self._keys.items() if s == DONE and ts < before]
            for k in old:
                del self._keys[k]
            return len(old)

    def next_seq(self, device: str) -> Optional[int]:
        with self._lock:
            return self._seq.get(device)

    def set_next_seq(self, device: str, seq: int) -> None:
        with self._lock:
            self._seq[device] = seq

    def add_dead(self, event: Event, error: str, attempts: int, now: float) -> int:
        with self._lock:
            did = self._next_dead
            self._next_dead += 1
            self._dead[did] = {"id": did, "event": event, "error": error, "attempts": attempts, "ts": now}
            return did

    def list_dead(self) -> List[Dict[str, Any]]:
        with self._lock:
            return list(self._dead.values())

    def remove_dead(self, did: int) -> None:
        with self._lock:
            self._dead.pop(did, None)

    def close(self) -> None:
        pass


class SQLiteStore:
    def __init__(self, path: str = ":memory:", synchronous: str = "NORMAL") -> None:
        """`synchronous`: NORMAL (default; safe against crashes, a power cut can lose the last few
        commits) or FULL (fsync every commit: safest, roughly 50-100x slower on typical disks)."""
        if synchronous.upper() not in ("OFF", "NORMAL", "FULL"):
            raise ValueError("synchronous must be OFF, NORMAL or FULL")
        self._db = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
        self._lock = threading.RLock()
        with self._lock:
            self._db.executescript(
                """
                PRAGMA journal_mode=WAL;
                PRAGMA synchronous={sync};
                CREATE TABLE IF NOT EXISTS keys(key TEXT PRIMARY KEY, state TEXT NOT NULL, ts REAL NOT NULL);
                CREATE TABLE IF NOT EXISTS seqs(device TEXT PRIMARY KEY, next INTEGER NOT NULL);
                CREATE TABLE IF NOT EXISTS dead(id INTEGER PRIMARY KEY AUTOINCREMENT, event TEXT NOT NULL,
                                                error TEXT, attempts INTEGER, ts REAL);
                """.format(sync=synchronous.upper())
            )

    def claim(self, key: str, now: float, lease: float) -> bool:
        with self._lock:
            self._db.execute("BEGIN IMMEDIATE")
            try:
                row = self._db.execute("SELECT state, ts FROM keys WHERE key=?", (key,)).fetchone()
                if row is not None and (row[0] != PENDING or now - row[1] < lease):
                    self._db.execute("COMMIT")
                    return False
                self._db.execute("INSERT OR REPLACE INTO keys(key,state,ts) VALUES(?,?,?)", (key, PENDING, now))
                self._db.execute("COMMIT")
                return True
            except Exception:
                self._db.execute("ROLLBACK")
                raise

    def _set(self, key: str, state: str, now: float) -> None:
        with self._lock:
            self._db.execute("INSERT OR REPLACE INTO keys(key,state,ts) VALUES(?,?,?)", (key, state, now))

    def complete(self, key: str, now: float) -> None:
        self._set(key, DONE, now)

    def mark_dead(self, key: str, now: float) -> None:
        self._set(key, DEAD, now)

    def purge(self, before: float) -> int:
        with self._lock:
            return self._db.execute("DELETE FROM keys WHERE state=? AND ts<?", (DONE, before)).rowcount

    def next_seq(self, device: str) -> Optional[int]:
        with self._lock:
            row = self._db.execute("SELECT next FROM seqs WHERE device=?", (device,)).fetchone()
            return None if row is None else row[0]

    def set_next_seq(self, device: str, seq: int) -> None:
        with self._lock:
            self._db.execute("INSERT OR REPLACE INTO seqs(device,next) VALUES(?,?)", (device, seq))

    def add_dead(self, event: Event, error: str, attempts: int, now: float) -> int:
        with self._lock:
            cur = self._db.execute(
                "INSERT INTO dead(event,error,attempts,ts) VALUES(?,?,?,?)",
                (json.dumps(event.to_dict(), default=str), error, attempts, now))
            return int(cur.lastrowid)

    def list_dead(self) -> List[Dict[str, Any]]:
        with self._lock:
            rows = self._db.execute("SELECT id,event,error,attempts,ts FROM dead ORDER BY id").fetchall()
        return [{"id": r[0], "event": Event.from_dict(json.loads(r[1])), "error": r[2], "attempts": r[3], "ts": r[4]}
                for r in rows]

    def remove_dead(self, did: int) -> None:
        with self._lock:
            self._db.execute("DELETE FROM dead WHERE id=?", (did,))

    def close(self) -> None:
        self._db.close()
