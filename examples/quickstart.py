"""Run: python examples/quickstart.py   -- a hostile stream goes in, clean ordered events come out."""
from eventguard import Event, EventGuard, SQLiteStore


def handle(event: Event) -> None:
    if event.payload == "boom":                       # simulate a downstream failure
        raise RuntimeError("database unavailable")
    print(f"  handled {event.device_id} seq={event.seq} payload={event.payload!r}")


guard = EventGuard(
    handle, SQLiteStore("quickstart.db"),             # state survives restarts
    first_seq=0, max_attempts=3, backoff=(0.01, 0.1), reorder_timeout=0.2,
    on_gap=lambda dev, first, last: print(f"  GAP: {dev} lost seq {first}..{last}"),
)

stream = [
    Event("cam-1", "a", seq=0, event_id="e0"),
    Event("cam-1", "c", seq=2, event_id="e2"),        # arrives early -> buffered
    Event("cam-1", "b", seq=1, event_id="e1"),        # fills the hole -> b, c released in order
    Event("cam-1", "b", seq=1, event_id="e1"),        # redelivery -> duplicate
    Event("cam-1", "boom", seq=3, event_id="e3"),     # handler fails -> retried -> dead-lettered
    Event("cam-1", "f", seq=5, event_id="e5"),        # seq 4 never arrives -> gap after the timeout
]
for e in stream:
    print(f"ingest seq={e.seq}")
    for o in guard.ingest(e):
        print(f"  -> {o.status}" + (f" ({o.error})" if o.error else ""))

import time; time.sleep(0.3)
guard.tick()                                          # in a service, guard.start_ticker() does this for you
print("stats:", dict(guard.stats))
print("dead letters:", [(d["event"].seq, d["error"]) for d in guard.store.list_dead()])
