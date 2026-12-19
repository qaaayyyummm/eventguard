"""EventGuard: deduplicate, order, retry and dead-letter device events."""
from __future__ import annotations

import threading
import time
from collections import Counter
from typing import Callable, Dict, List, Optional, Tuple

from .models import BUFFERED, DEAD_LETTERED, DROPPED_LATE, DUPLICATE, PROCESSED, Event, Outcome
from .stores import MemoryStore

Handler = Callable[[Event], None]
GapCallback = Callable[[str, int, int], None]


class EventGuard:
    """Wrap a handler so it sees each event at most once, in order, with bounded retries.

    Guarantees (per the configuration below):
      * a handler call succeeds at most once per idempotency key;
      * events carrying a per-device `seq` are handled in order, waiting up to
        `reorder_timeout` seconds for a missing one before declaring a gap;
      * a failing handler is retried with exponential backoff, then the event is
        dead-lettered and the device's sequence moves on (one bad event never blocks a device).
    Out-of-order events waiting in the reorder buffer live in memory only.
    """

    def __init__(
        self,
        handler: Handler,
        store=None,
        *,
        max_attempts: int = 3,
        backoff: Tuple[float, float] = (0.1, 5.0),
        reorder_timeout: float = 2.0,
        max_buffer: int = 1000,
        lease: float = 60.0,
        dedup_ttl: float = 86_400.0,
        late_policy: str = "process",   # process | drop events that arrive after their gap was declared
        first_seq: Optional[int] = None,  # sequence number every new device starts at (None = adopt the first seen)
        on_gap: Optional[GapCallback] = None,
        clock: Callable[[], float] = time.time,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        if late_policy not in ("process", "drop"):
            raise ValueError("late_policy must be 'process' or 'drop'")
        if max_attempts < 1:
            raise ValueError("max_attempts must be >= 1")
        self.handler, self.store = handler, store or MemoryStore()
        self.max_attempts, self.backoff = max_attempts, backoff
        self.reorder_timeout, self.max_buffer = reorder_timeout, max_buffer
        self.lease, self.dedup_ttl = lease, dedup_ttl
        self.late_policy, self.on_gap, self.first_seq = late_policy, on_gap, first_seq
        self.clock, self.sleep = clock, sleep
        self.stats: Counter = Counter()
        self._buffers: Dict[str, Dict[int, Tuple[Event, float]]] = {}
        self._since_purge = 0
        self._next_check = float("inf")      # earliest time a buffered event could time out
        self._lock = threading.RLock()       # one ingest/tick/replay at a time (see README, "Limits")
        self._ticker: Optional[threading.Thread] = None
        self._stop = threading.Event()

    # -- public API ---------------------------------------------------
    def ingest(self, event: Event) -> List[Outcome]:
        """Handle one event. Thread-safe: calls are serialised, handler included."""
        with self._lock:
            now = self.clock()
            out: List[Outcome] = []
            self.stats["received"] += 1
            if event.seq is None:
                out.append(self._process(event))
            else:
                self._ingest_sequenced(event, now, out)
            self._flush_timeouts(now, out)
            self._maybe_purge(now)
            return out

    def tick(self) -> List[Outcome]:
        """Release timed-out gaps. Call periodically, use `start_ticker()`, or call before shutdown."""
        with self._lock:
            out: List[Outcome] = []
            self._flush_timeouts(self.clock(), out)
            return out

    def start_ticker(self, interval: float = 0.5) -> None:
        """Run `tick()` on a background daemon thread so gaps are released even when no events arrive."""
        if self._ticker is not None and self._ticker.is_alive():
            return
        self._stop.clear()

        def loop() -> None:
            while not self._stop.wait(interval):
                try:
                    self.tick()
                except Exception:  # a failing on_gap callback must not kill the ticker
                    self.stats["ticker_errors"] += 1

        self._ticker = threading.Thread(target=loop, name="eventguard-ticker", daemon=True)
        self._ticker.start()

    def stop_ticker(self) -> None:
        self._stop.set()
        if self._ticker is not None:
            self._ticker.join(timeout=5)
            self._ticker = None

    def replay_dead_letters(self) -> Dict[str, int]:
        with self._lock:
            ok = failed = 0
            for item in self.store.list_dead():
                event: Event = item["event"]
                attempts, error = self._call_with_retry(event)
                if error is None:
                    self.store.complete(event.key(), self.clock())
                    self.store.remove_dead(item["id"])
                    self.stats["replayed"] += 1
                    ok += 1
                else:
                    failed += 1
            return {"replayed": ok, "still_failing": failed}

    @property
    def buffered(self) -> int:
        with self._lock:
            return sum(len(b) for b in self._buffers.values())

    # -- ordering -----------------------------------------------------
    def _ingest_sequenced(self, event: Event, now: float, out: List[Outcome]) -> None:
        dev = event.device_id
        nxt = self.store.next_seq(dev)
        if nxt is None:  # first sight of this device: start at `first_seq`, or adopt the first number seen
            nxt = event.seq if self.first_seq is None else self.first_seq
            self.store.set_next_seq(dev, nxt)
        buf = self._buffers.get(dev)
        if event.seq < nxt:
            if self.late_policy == "drop":
                self.stats["dropped_late"] += 1
                out.append(Outcome(event, DROPPED_LATE, late=True))
            else:
                res = self._process(event)
                if res.status != DUPLICATE:  # a redelivery of something already handled is just a duplicate
                    res.late = True
                    self.stats["late"] += 1
                out.append(res)
        elif buf is not None and event.seq in buf:
            self.stats["duplicate"] += 1
            out.append(Outcome(event, DUPLICATE))
        elif event.seq == nxt:
            out.append(self._process(event))
            self.store.set_next_seq(dev, nxt + 1)
            self._drain(dev, out)
        else:
            buf = self._buffers.setdefault(dev, {})
            buf[event.seq] = (event, now)
            self._next_check = min(self._next_check, now + self.reorder_timeout)
            self.stats["buffered"] += 1
            out.append(Outcome(event, BUFFERED))
            if len(buf) > self.max_buffer:
                self._declare_gap(dev, out)

    def _drain(self, dev: str, out: List[Outcome]) -> None:
        buf = self._buffers.get(dev)
        if not buf:
            return
        nxt = self.store.next_seq(dev)
        while nxt in buf:
            event, _ = buf.pop(nxt)
            out.append(self._process(event))
            nxt += 1
            self.store.set_next_seq(dev, nxt)
        if not buf:
            del self._buffers[dev]          # keep no state for devices that are in order

    def _declare_gap(self, dev: str, out: List[Outcome]) -> None:
        buf = self._buffers[dev]
        nxt = self.store.next_seq(dev)
        first = min(buf)
        self.stats["gaps"] += 1
        self.stats["missing"] += first - nxt
        if self.on_gap:
            self.on_gap(dev, nxt, first - 1)
        self.store.set_next_seq(dev, first)
        self._drain(dev, out)

    def _flush_timeouts(self, now: float, out: List[Outcome]) -> None:
        if now < self._next_check:
            return                           # nothing can have timed out yet: skip the scan
        oldest = float("inf")
        for dev, buf in list(self._buffers.items()):
            while buf and now - min(t for _, t in buf.values()) >= self.reorder_timeout:
                self._declare_gap(dev, out)
            if buf:
                oldest = min(oldest, min(t for _, t in buf.values()))
        self._next_check = oldest + self.reorder_timeout

    # -- processing ---------------------------------------------------
    def _call_with_retry(self, event: Event) -> Tuple[int, Optional[str]]:
        delay = self.backoff[0]
        error: Optional[str] = None
        for attempt in range(1, self.max_attempts + 1):
            try:
                self.handler(event)
                return attempt, None
            except Exception as exc:  # the handler is user code; any failure is retryable
                error = f"{type(exc).__name__}: {exc}"
                if attempt < self.max_attempts:
                    self.stats["retries"] += 1
                    self.sleep(delay)
                    delay = min(delay * 2, self.backoff[1])
        return self.max_attempts, error

    def _process(self, event: Event) -> Outcome:
        now = self.clock()
        key = event.key()
        if not self.store.claim(key, now, self.lease):
            self.stats["duplicate"] += 1
            return Outcome(event, DUPLICATE)
        attempts, error = self._call_with_retry(event)
        if error is None:
            self.store.complete(key, self.clock())
            self.stats["processed"] += 1
            return Outcome(event, PROCESSED, attempts=attempts)
        self.store.mark_dead(key, self.clock())
        self.store.add_dead(event, error, attempts, self.clock())
        self.stats["dead_lettered"] += 1
        return Outcome(event, DEAD_LETTERED, attempts=attempts, error=error)

    def _maybe_purge(self, now: float) -> None:
        self._since_purge += 1
        if self._since_purge >= 1000:
            self._since_purge = 0
            self.stats["purged"] += self.store.purge(now - self.dedup_ttl)
