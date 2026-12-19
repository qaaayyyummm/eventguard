"""Throughput benchmark: python examples/benchmark.py  (numbers depend on your machine and disk)."""
import os
import platform
import tempfile
import time

from eventguard import Event, EventGuard, MemoryStore, SQLiteStore


def run(label, store, devices, per_device, handler=lambda e: None):
    guard = EventGuard(handler, store, reorder_timeout=60)
    events = [Event(f"dev-{d}", {"v": i}, seq=i, event_id=f"{d}-{i}")
              for i in range(per_device) for d in range(devices)]
    t0 = time.perf_counter()
    for e in events:
        guard.ingest(e)
    dt = time.perf_counter() - t0
    assert guard.stats["processed"] == len(events), guard.stats
    print(f"{label:<44} {len(events) / dt:>10,.0f} events/s   ({len(events):,} events, {dt:.2f}s)")


def main():
    print(f"Python {platform.python_version()} on {platform.system()}; handler is a no-op, events arrive in order\n")
    run("memory store,   100 devices", MemoryStore(), 100, 500)
    run("memory store, 10000 devices", MemoryStore(), 10_000, 5)
    with tempfile.TemporaryDirectory() as d:
        s1 = SQLiteStore(os.path.join(d, "a.db")); run("sqlite store,   100 devices", s1, 100, 100); s1.close()
        s2 = SQLiteStore(os.path.join(d, "b.db")); run("sqlite store, 10000 devices", s2, 10_000, 1); s2.close()


if __name__ == "__main__":
    main()
