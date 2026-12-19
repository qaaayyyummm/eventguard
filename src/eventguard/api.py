"""Optional FastAPI integration: `pip install "eventguard[api]"`.

    from eventguard import EventGuard
    from eventguard.api import create_app
    app = create_app(EventGuard(my_handler))      # run with: uvicorn module:app

There is no authentication: put it behind your gateway or add a FastAPI dependency.
The handler runs inside the request, so a slow handler or long retry backoff delays the response.
"""
from __future__ import annotations

from typing import Optional

from fastapi import FastAPI, HTTPException

from .guard import EventGuard
from .models import Event


def _is_num(v) -> bool:
    return isinstance(v, (int, float)) and not isinstance(v, bool)


def _parse(body) -> Event:
    if not isinstance(body, dict):
        raise HTTPException(422, "body must be a JSON object")
    dev = body.get("device_id")
    if not isinstance(dev, str) or not dev:
        raise HTTPException(422, "device_id (non-empty string) is required")
    if body.get("seq") is not None and (not isinstance(body["seq"], int) or isinstance(body["seq"], bool)):
        raise HTTPException(422, "seq must be an integer")
    if body.get("ts") is not None and not _is_num(body["ts"]):
        raise HTTPException(422, "ts must be a number (unix seconds)")
    for name in ("event_id", "type"):
        if body.get(name) is not None and not isinstance(body[name], str):
            raise HTTPException(422, f"{name} must be a string")
    fields = {k: body[k] for k in ("device_id", "payload", "type", "seq", "event_id", "ts")
              if k in body and body[k] is not None}
    return Event(**fields)


def create_app(guard: EventGuard, tick_interval: Optional[float] = 0.5) -> FastAPI:
    """`tick_interval`: run the gap-release ticker while the app is up (None to drive `/tick` yourself)."""
    from contextlib import asynccontextmanager

    @asynccontextmanager
    async def lifespan(app):
        if tick_interval:
            guard.start_ticker(tick_interval)
        try:
            yield
        finally:
            guard.stop_ticker()

    app = FastAPI(title="EventGuard ingest", lifespan=lifespan)

    @app.post("/events")
    def ingest(body: dict):
        outcomes = guard.ingest(_parse(body))
        return {"outcomes": [{"key": o.event.key(), "seq": o.event.seq, "status": o.status,
                              "attempts": o.attempts, "late": o.late, "error": o.error} for o in outcomes]}

    @app.post("/tick")
    def tick():
        return {"released": len(guard.tick())}

    @app.get("/stats")
    def stats():
        return {**dict(guard.stats), "buffered_now": guard.buffered}

    @app.get("/health")
    def health():
        return {"ok": True}

    @app.get("/dead-letters")
    def dead():
        return [{"id": d["id"], "event": d["event"].to_dict(), "error": d["error"], "attempts": d["attempts"]}
                for d in guard.store.list_dead()]

    @app.post("/dead-letters/replay")
    def replay():
        return guard.replay_dead_letters()

    return app
