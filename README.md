# EventGuard

[![CI](https://github.com/qaaayyyummm/eventguard/actions/workflows/ci.yml/badge.svg)](https://github.com/qaaayyyummm/eventguard/actions/workflows/ci.yml)

**Reliable event ingestion for unreliable devices.** Cameras, sensors and gateways resend, reorder, delay and drop events. Your handler should still see each event once, in order, and a failing downstream system should never corrupt your state.

EventGuard wraps your handler with:

- **Idempotency / deduplication.** By the device's `event_id`, or a stable content hash. A handler succeeds at most once per key.
- **Per-device ordering.** Out-of-order events wait in a bounded reorder buffer; a missing sequence number is declared a **gap** after a timeout and reported through a callback.
- **Retries with exponential backoff**, then a **dead-letter queue**. A poison event never blocks the device behind it, and dead letters can be replayed after you fix the bug.
- **Crash safety.** Claims carry a lease: if a worker dies mid-event, the event can be taken again after the lease expires. SQLite store survives restarts.
- **Thread-safe**, with a background ticker that releases gaps even when no events arrive.
- **A chaos simulator** that hammers it with duplicates, reordering, drops and handler failures, then checks the invariants.

Pure Python, no runtime dependencies. FastAPI integration is optional.

## Install

```bash
pip install -e .            # from a clone; a PyPI release is planned
pip install -e ".[api]"     # with the FastAPI router
```

Try it in 10 seconds, no setup: `python examples/quickstart.py` shows duplicates, reordering, a gap and a dead letter on a tiny stream.

## Quick start

```python
from eventguard import Event, EventGuard, SQLiteStore

def handle(event: Event) -> None:
    save_reading(event.device_id, event.payload)      # your code; raise to signal failure

guard = EventGuard(handle, SQLiteStore("guard.db"),
                   first_seq=0,                  # devices start at 0; a lost first event is then detected
                   max_attempts=4, reorder_timeout=2.0,
                   on_gap=lambda dev, first, last: print(f"{dev} lost seq {first}..{last}"))

for outcome in guard.ingest(Event("cam-07", payload={"plate": "ABC 123"}, seq=41, event_id="e-41")):
    print(outcome.status)       # processed | duplicate | buffered | dead_lettered | dropped_late

guard.start_ticker()            # background thread releases timed-out gaps (or call guard.tick() yourself)
guard.replay_dead_letters()     # after fixing the bug that caused failures
```

Over HTTP (see `examples/fastapi_app.py`):

```python
from eventguard.api import create_app
app = create_app(guard)   # POST /events, GET /stats, /health, /dead-letters; POST /dead-letters/replay
```

Request body: `{"device_id": "cam-1", "seq": 41, "event_id": "e-41", "ts": 1766000000.0, "type": "reading", "payload": {...}}`
(only `device_id` is required; wrong field types return 422). There is no authentication built in.

## Prove it holds: chaos mode

```bash
eventguard chaos --devices 5 --per-device 200 --dup 0.15 --reorder 0.25 --drop 0.03 --fail 0.10
```

```
events_sent                    1000
delivered_incl_duplicates      1101
duplicates_injected            135
reordered_events               241
dropped_in_transit             34
handler_calls_succeeded        965
duplicates_suppressed          135
retries                        122
dead_lettered                  1
gaps_declared                  33
missing_reported               34
RESULT: all invariants hold
```

The invariants checked on every run: no event handled twice; every delivered event is processed or dead-lettered; events arrive in order per device; every detectable drop is reported; nothing is stuck in the buffer. The test suite also breaks dedup and ordering on purpose to confirm the simulator catches it. Use `run_chaos()` to test your own configuration, or `make_stream()` to feed a simulated hostile stream into your own pipeline.

## Semantics worth knowing

- **At-most-once success per key, not exactly-once side effects.** If your handler does something external and then crashes before returning, that side effect can repeat after the lease expires. Make the handler itself idempotent where you can.
- **First event baseline.** By default the first sequence number seen for a device becomes its baseline, so a dropped first event is invisible. If your devices start at a known number, pass `first_seq=0` (or 1) and early arrivals wait for the missing ones instead.
- **Content-hash keys.** Without an `event_id`, the key is a hash of device, seq, ts, type and payload. Two genuinely different events with identical content (same payload, no `seq`, no `ts`) look like duplicates. Send an `event_id`, a `seq` or a `ts` whenever you can.
- **The reorder buffer is in memory.** Buffered events are lost on a crash; devices that retry (or your upstream queue) refill them. Dedup state and sequence progress are persisted by `SQLiteStore`.
- **Dead-lettered events advance the sequence.** One bad event does not block a device.
- **Late events** (arriving after their gap was declared) are processed and flagged `late=True`, or dropped with `late_policy="drop"`.

## Performance

`python examples/benchmark.py` (no-op handler, in-order events, one Windows laptop, Python 3.12; yours will differ):

| Store | Devices | Events per second |
|---|---|---|
| Memory | 100 | ~380,000 |
| Memory | 10,000 | ~360,000 |
| SQLite | 100 | ~10,000 |
| SQLite | 10,000 | ~7,500 |

These are the library's own overhead. Your handler's time is added to each event. SQLite uses WAL with `synchronous=NORMAL` (a crash is safe; a power cut can lose the last few commits). Pass `SQLiteStore(path, synchronous="FULL")` to fsync every commit, which is much slower.

## Limits (v0.1)

Read these before depending on it.

- **One process, one store.** Ordering and dedup state live in one guard and one SQLite file. There is no Redis/Postgres backend, so you cannot run several workers against the same state. To scale, shard by device ID across processes, each with its own database.
- **Calls are serialised.** `ingest()` is thread-safe but takes one lock, handler included, so a slow handler (a network call, a long retry backoff) blocks every other event. If the handler is slow, put a queue in front or shard.
- **Retries block.** Backoff sleeps happen inside `ingest()`. Over HTTP the response waits for the handler and its retries.
- **No authentication, rate limiting or TLS** in the optional API. Put it behind your gateway.
- **Buffered events are not durable** (see above). The dead-letter table and dedup keys grow until purged; dedup keys are purged after `dedup_ttl` (default 24 h), dead letters only when replayed.
- **Tested on synthetic chaos**, including restart with a SQLite file, not yet against production traffic. Early feedback and bug reports are welcome.

## Development

```bash
pip install -e ".[dev]"
pytest
```

MIT licensed.
