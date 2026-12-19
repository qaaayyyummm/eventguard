# EventGuard v0.1.0

First public release.

- Idempotency / deduplication by `event_id` or content hash
- Per-device ordering with a bounded reorder buffer and gap detection with a callback
- Retries with exponential backoff, dead-letter queue and replay
- Lease-based claims so a crashed worker's event can be taken again
- Memory and SQLite stores; optional FastAPI router
- Chaos simulator and `eventguard chaos`, which checks the invariants
- Thread-safe `ingest`/`tick`/`replay_dead_letters`; background `start_ticker()` / `stop_ticker()`
- `first_seq` option so a lost first event is detected
- Scales to many devices (no per-event scan of idle devices); SQLite store uses WAL + `synchronous=NORMAL`
- FastAPI router validates field types, adds `/health`, runs the ticker in its lifespan
- `examples/` (quickstart, FastAPI app, benchmark); typed package (`py.typed`)

Known limits: at-most-once handler success per key, not exactly-once side effects; the reorder buffer is in memory; one process and one store (shard by device to scale); calls are serialised under one lock. See the README's Limits section.
