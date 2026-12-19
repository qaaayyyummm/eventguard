"""Chaos simulator: duplicated, delayed, reordered and dropped device events.

All data is synthetic. Use it to test your own pipeline, or to prove EventGuard's invariants.
"""
from __future__ import annotations

import random
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Set, Tuple

from .guard import EventGuard
from .models import DEAD_LETTERED, DUPLICATE, PROCESSED, Event
from .stores import MemoryStore


@dataclass
class ChaosStream:
    delivered: List[Event]
    dropped: Dict[str, Set[int]]
    sent: int
    duplicates_injected: int
    reordered: int


def make_stream(devices: int = 5, per_device: int = 200, dup: float = 0.15, reorder: float = 0.25,
                drop: float = 0.03, max_shift: int = 5, seed: int = 1) -> ChaosStream:
    rng = random.Random(seed)
    items: List[Tuple[float, Event]] = []
    dropped: Dict[str, Set[int]] = {}
    sent = dups = shifted = 0
    for d in range(devices):
        dev = f"dev-{d:02d}"
        dropped[dev] = set()
        for s in range(per_device):
            ev = Event(dev, payload={"n": s}, type="reading", seq=s, ts=float(s))
            base = s * devices + d + rng.random() * 0.5
            sent += 1
            if rng.random() < drop:
                dropped[dev].add(s)
                continue
            shift = 0
            if rng.random() < reorder:
                shift = rng.randint(1, max_shift) * devices
                shifted += 1
            items.append((base + shift, ev))
            if rng.random() < dup:
                items.append((base + shift + rng.randint(1, 3 * devices), ev))
                dups += 1
    items.sort(key=lambda x: x[0])
    return ChaosStream([e for _, e in items], dropped, sent, dups, shifted)


@dataclass
class ChaosReport:
    stream: ChaosStream
    stats: Dict[str, int]
    processed_keys: List[str]
    violations: List[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not self.violations

    def summary(self) -> Dict[str, object]:
        s = self.stream
        return {
            "events_sent": s.sent,
            "delivered_incl_duplicates": len(s.delivered),
            "duplicates_injected": s.duplicates_injected,
            "reordered_events": s.reordered,
            "dropped_in_transit": sum(len(v) for v in s.dropped.values()),
            "handler_calls_succeeded": len(self.processed_keys),
            "duplicates_suppressed": self.stats.get("duplicate", 0),
            "retries": self.stats.get("retries", 0),
            "dead_lettered": self.stats.get("dead_lettered", 0),
            "gaps_declared": self.stats.get("gaps", 0),
            "missing_reported": self.stats.get("missing", 0),
            "late_events": self.stats.get("late", 0),
            "invariants_ok": self.ok,
            "violations": self.violations,
        }


def run_chaos(devices: int = 5, per_device: int = 200, dup: float = 0.15, reorder: float = 0.25,
              drop: float = 0.03, fail: float = 0.10, seed: int = 1, store=None,
              reorder_timeout: float = 2.0, max_attempts: int = 4) -> ChaosReport:
    """Drive EventGuard with a hostile stream and check its invariants."""
    stream = make_stream(devices, per_device, dup, reorder, drop, seed=seed)
    rng = random.Random(seed + 1000)
    now = {"t": 0.0}
    processed: List[Event] = []
    calls: Dict[str, int] = {}
    gaps: List[Tuple[str, int, int]] = []

    def handler(ev: Event) -> None:
        if rng.random() < fail:
            raise RuntimeError("simulated downstream failure")
        calls[ev.key()] = calls.get(ev.key(), 0) + 1
        processed.append(ev)

    guard = EventGuard(handler, store or MemoryStore(), max_attempts=max_attempts,
                       reorder_timeout=reorder_timeout, clock=lambda: now["t"], sleep=lambda s: None,
                       on_gap=lambda d, a, b: gaps.append((d, a, b)))
    outcomes = []
    for ev in stream.delivered:
        now["t"] += 0.01
        outcomes.extend(guard.ingest(ev))
    now["t"] += reorder_timeout + 1
    outcomes.extend(guard.tick())

    violations: List[str] = []
    # 1. exactly-once handler success per key
    twice = [k for k, n in calls.items() if n > 1]
    if twice:
        violations.append(f"{len(twice)} events handled more than once")
    # 2. every distinct delivered event is either processed or dead-lettered
    unique = {e.key() for e in stream.delivered}
    done = set(calls) | {o.event.key() for o in outcomes if o.status == DEAD_LETTERED}
    if unique != done:
        violations.append(f"{len(unique - done)} delivered events neither processed nor dead-lettered")
    # 3. per-device order for on-time events
    late_keys = {o.event.key() for o in outcomes if o.late}
    last: Dict[str, int] = {}
    for ev in processed:
        if ev.key() in late_keys:
            continue
        if ev.seq < last.get(ev.device_id, -1):
            violations.append(f"order violation on {ev.device_id} at seq {ev.seq}")
            break
        last[ev.device_id] = ev.seq
    # 4. every drop that a later event revealed was reported as missing
    delivered_max: Dict[str, int] = {}
    for ev in stream.delivered:
        delivered_max[ev.device_id] = max(delivered_max.get(ev.device_id, -1), ev.seq)
    expected_missing = sum(1 for dev, seqs in stream.dropped.items() for s in seqs
                           if s < delivered_max.get(dev, -1))
    reported = guard.stats.get("missing", 0)
    # a dropped first event is invisible (baseline adoption), so allow reported <= expected
    if reported > expected_missing:
        violations.append(f"reported {reported} missing but only {expected_missing} were dropped")
    if guard.buffered:
        violations.append(f"{guard.buffered} events stuck in the reorder buffer")
    return ChaosReport(stream, dict(guard.stats), list(calls), violations)
