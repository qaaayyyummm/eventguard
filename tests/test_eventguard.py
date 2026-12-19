import pytest

from eventguard import (DEAD_LETTERED, DROPPED_LATE, DUPLICATE, PROCESSED, BUFFERED, Event, EventGuard,
                        MemoryStore, SQLiteStore, run_chaos)
from eventguard.cli import main


class Clock:
    def __init__(self):
        self.t = 0.0
    def __call__(self):
        return self.t


def make(handler=None, **kw):
    seen = []
    clock = Clock()
    guard = EventGuard(handler or (lambda e: seen.append(e)), clock=clock, sleep=lambda s: None, **kw)
    return guard, seen, clock


def ev(seq, dev="d1", **kw):
    return Event(dev, payload=seq, seq=seq, **kw)


def test_duplicate_by_event_id():
    g, seen, _ = make()
    e = Event("d", payload=1, event_id="abc")
    assert g.ingest(e)[0].status == PROCESSED
    assert g.ingest(e)[0].status == DUPLICATE
    assert len(seen) == 1


def test_duplicate_by_content_hash_without_id():
    g, seen, _ = make()
    assert g.ingest(Event("d", payload={"a": 1}, ts=5.0))[0].status == PROCESSED
    assert g.ingest(Event("d", payload={"a": 1}, ts=5.0))[0].status == DUPLICATE
    assert g.ingest(Event("d", payload={"a": 2}, ts=5.0))[0].status == PROCESSED


def test_in_order_processing_and_reordering():
    g, seen, _ = make()
    g.ingest(ev(0))
    out = g.ingest(ev(2))
    assert out[0].status == BUFFERED and g.buffered == 1
    out = g.ingest(ev(1))
    assert [o.event.seq for o in out] == [1, 2] and all(o.status == PROCESSED for o in out)
    assert [e.seq for e in seen] == [0, 1, 2] and g.buffered == 0


def test_gap_declared_after_timeout_and_reported():
    gaps = []
    g, seen, clock = make(reorder_timeout=2.0, on_gap=lambda d, a, b: gaps.append((d, a, b)))
    g.ingest(ev(0)); g.ingest(ev(3)); g.ingest(ev(4))
    clock.t = 1.0
    assert g.tick() == []                      # still waiting
    clock.t = 2.5
    out = g.tick()
    assert [o.event.seq for o in out] == [3, 4]
    assert gaps == [("d1", 1, 2)] and g.stats["missing"] == 2


def test_late_event_after_gap_is_processed_and_flagged():
    g, seen, clock = make(reorder_timeout=1.0)
    g.ingest(ev(0)); g.ingest(ev(2))
    clock.t = 2.0
    g.tick()
    res = g.ingest(ev(1))[0]
    assert res.status == PROCESSED and res.late
    assert g.ingest(ev(1))[0].status == DUPLICATE   # redelivery of the late event is still deduplicated


def test_late_policy_drop():
    g, _, clock = make(reorder_timeout=1.0, late_policy="drop")
    g.ingest(ev(0)); g.ingest(ev(2))
    clock.t = 2.0
    g.tick()
    assert g.ingest(ev(1))[0].status == DROPPED_LATE


def test_buffer_overflow_forces_gap():
    g, seen, _ = make(max_buffer=3, reorder_timeout=999)
    g.ingest(ev(0))
    for s in (2, 3, 4, 5):
        g.ingest(ev(s))
    assert g.stats["gaps"] == 1 and [e.seq for e in seen] == [0, 2, 3, 4, 5]


def test_retries_then_success():
    calls = {"n": 0}
    def flaky(e):
        calls["n"] += 1
        if calls["n"] < 3:
            raise ConnectionError("db down")
    g, _, _ = make(flaky, max_attempts=3)
    res = g.ingest(Event("d", payload=1, event_id="x"))[0]
    assert res.status == PROCESSED and res.attempts == 3 and g.stats["retries"] == 2


def test_backoff_delays_are_exponential_and_capped():
    delays = []
    def boom(e):
        raise RuntimeError("x")
    g = EventGuard(boom, max_attempts=5, backoff=(0.1, 0.3), sleep=delays.append, clock=lambda: 0.0)
    g.ingest(Event("d", payload=1, event_id="x"))
    assert delays == [0.1, 0.2, 0.3, 0.3]


def test_dead_letter_does_not_block_sequence_and_can_be_replayed():
    state = {"broken": True}
    handled = []
    def handler(e):
        if e.seq == 1 and state["broken"]:
            raise RuntimeError("poison")
        handled.append(e.seq)
    g, _, _ = make(handler, max_attempts=2)
    outs = [g.ingest(ev(s))[0] for s in (0, 1, 2)]
    assert [o.status for o in outs] == [PROCESSED, DEAD_LETTERED, PROCESSED]
    assert handled == [0, 2]                                  # device not blocked by the bad event
    assert g.ingest(ev(1))[0].status == DUPLICATE             # redelivery does not re-enter the pipeline
    assert len(g.store.list_dead()) == 1
    assert g.replay_dead_letters() == {"replayed": 0, "still_failing": 1}
    state["broken"] = False
    assert g.replay_dead_letters() == {"replayed": 1, "still_failing": 0}
    assert handled == [0, 2, 1] and g.store.list_dead() == []


def test_crashed_worker_claim_expires_after_lease():
    store = MemoryStore()
    assert store.claim("k", 0.0, lease=10)
    assert not store.claim("k", 5.0, lease=10)    # another worker is (still) processing it
    assert store.claim("k", 11.0, lease=10)       # lease expired: safe to retake


def test_sqlite_store_persists_across_restart(tmp_path):
    path = str(tmp_path / "guard.db")
    handled = []
    g1 = EventGuard(handled.append, SQLiteStore(path), clock=lambda: 0.0)
    g1.ingest(ev(0)); g1.ingest(ev(1))
    g1.store.close()
    g2 = EventGuard(handled.append, SQLiteStore(path), clock=lambda: 1.0)
    assert g2.ingest(ev(1))[0].status in (DUPLICATE,)        # seen before the restart
    assert [o.status for o in g2.ingest(ev(2))] == [PROCESSED]   # sequence resumes at 2
    assert [e.seq for e in handled] == [0, 1, 2]


def test_sqlite_dead_letters_roundtrip(tmp_path):
    store = SQLiteStore(str(tmp_path / "d.db"))
    g = EventGuard(lambda e: (_ for _ in ()).throw(RuntimeError("no")), store, max_attempts=1,
                   clock=lambda: 0.0, sleep=lambda s: None)
    g.ingest(Event("d", payload={"x": 1}, event_id="q"))
    dead = store.list_dead()
    assert dead[0]["event"].payload == {"x": 1} and dead[0]["attempts"] == 1


def test_purge_removes_only_old_done_keys():
    s = MemoryStore()
    s.claim("old", 0.0, 10); s.complete("old", 0.0)
    s.claim("new", 100.0, 10); s.complete("new", 100.0)
    assert s.purge(50.0) == 1
    assert s.claim("old", 101.0, 10)       # forgotten, so would be processed again
    assert not s.claim("new", 101.0, 10)


@pytest.mark.parametrize("seed", [1, 2, 3, 7, 42])
def test_chaos_invariants_hold_across_seeds(seed):
    report = run_chaos(devices=6, per_device=150, seed=seed)
    assert report.ok, report.violations
    s = report.summary()
    assert s["duplicates_suppressed"] > 0 and s["retries"] > 0 and s["gaps_declared"] > 0


def test_chaos_with_sqlite_store():
    assert run_chaos(devices=3, per_device=80, store=SQLiteStore(":memory:")).ok


def test_chaos_extreme_conditions():
    assert run_chaos(devices=4, per_device=100, dup=0.6, reorder=0.7, drop=0.2, fail=0.4, seed=9, max_attempts=3).ok


def test_cli(capsys):
    assert main(["chaos", "--devices", "3", "--per-device", "60"]) == 0
    assert "all invariants hold" in capsys.readouterr().out


def test_fastapi_integration():
    pytest.importorskip("fastapi")
    from fastapi.testclient import TestClient
    from eventguard.api import create_app
    seen = []
    app = create_app(EventGuard(seen.append))
    c = TestClient(app)
    body = {"device_id": "d", "seq": 0, "payload": {"v": 1}}
    assert c.post("/events", json=body).json()["outcomes"][0]["status"] == "processed"
    assert c.post("/events", json=body).json()["outcomes"][0]["status"] == "duplicate"
    assert c.post("/events", json={"payload": 1}).status_code == 422
    assert c.get("/stats").json()["processed"] == 1
    assert len(seen) == 1


# ---- concurrency, ticker, API validation, scaling (added for 0.1.1) ----------------------------

def test_concurrent_ingest_is_exactly_once_and_ordered():
    import random
    import threading
    import time
    handled = []

    def slow_handler(e):                     # yields the GIL mid-event so unsynchronised code would interleave
        time.sleep(0.0002)
        handled.append(e)

    guard = EventGuard(slow_handler, reorder_timeout=60, first_seq=0)
    events = [Event(f"d{d}", payload=i, seq=i, event_id=f"{d}-{i}") for d in range(5) for i in range(200)]
    stream = events + events[::3]            # duplicates
    random.Random(7).shuffle(stream)

    def worker(chunk):
        for e in chunk:
            guard.ingest(e)

    threads = [threading.Thread(target=worker, args=(stream[i::8],)) for i in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    guard.tick()
    keys = [e.key() for e in handled]
    assert len(keys) == len(set(keys)) == len(events)
    for d in range(5):
        seqs = [e.seq for e in handled if e.device_id == f"d{d}"]
        assert seqs == sorted(seqs)
    assert guard.buffered == 0


def test_background_ticker_releases_gaps():
    import time
    gaps = []
    guard = EventGuard(lambda e: None, reorder_timeout=0.05, on_gap=lambda *a: gaps.append(a))
    guard.ingest(Event("d", seq=0))
    guard.ingest(Event("d", seq=2))          # seq 1 missing
    guard.start_ticker(0.02)
    deadline = time.time() + 3
    while not gaps and time.time() < deadline:
        time.sleep(0.02)
    guard.stop_ticker()
    assert gaps == [("d", 1, 1)]
    assert guard.buffered == 0


def test_many_idle_devices_do_not_slow_ingest_or_leak_buffers():
    guard = EventGuard(lambda e: None, reorder_timeout=60)
    for d in range(3000):
        guard.ingest(Event(f"d{d}", seq=0))
    assert guard._buffers == {}              # in-order devices keep no buffer state


@pytest.mark.parametrize("bad", [{"device_id": "d", "seq": "7"}, {"device_id": "d", "seq": True},
                                 {"device_id": "d", "ts": "yesterday"}, {"device_id": 5},
                                 {"device_id": "d", "event_id": 3}, {"device_id": "d", "type": []}])
def test_api_rejects_bad_field_types(bad):
    pytest.importorskip("fastapi")
    from fastapi.testclient import TestClient
    from eventguard.api import create_app
    c = TestClient(create_app(EventGuard(lambda e: None)))
    assert c.post("/events", json=bad).status_code == 422


def test_first_seq_makes_a_dropped_first_event_visible():
    gaps = []
    guard, seen, clock = make(first_seq=0, reorder_timeout=1, on_gap=lambda *a: gaps.append(a))
    guard.ingest(ev(2))                      # seq 0 and 1 never arrive
    clock.t = 5
    guard.tick()
    assert gaps == [("d1", 0, 1)] and [e.seq for e in seen] == [2]


def test_concurrent_gap_release_never_crashes_or_double_handles():
    """Tiny reorder timeout + real clock + 8 threads: gaps are declared while other threads drain."""
    import random
    import threading
    import time
    handled, errors = [], []

    def slow_handler(e):
        time.sleep(0.0001)
        handled.append(e)

    guard = EventGuard(slow_handler, reorder_timeout=0.0005, first_seq=0)
    events = [Event(f"d{d}", payload=i, seq=i, event_id=f"{d}-{i}") for d in range(4) for i in range(150)]
    stream = events + events[::2]
    random.Random(3).shuffle(stream)

    def worker(chunk):
        try:
            for e in chunk:
                guard.ingest(e)
                time.sleep(0.0001)
        except Exception as exc:  # noqa: BLE001 - any exception here is the failure we are hunting
            errors.append(repr(exc))

    threads = [threading.Thread(target=worker, args=(stream[i::8],)) for i in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    time.sleep(0.01)
    guard.tick()
    keys = [e.key() for e in handled]
    assert errors == []
    assert len(keys) == len(set(keys)) == len(events)     # every event exactly once, none lost
    assert guard.buffered == 0
