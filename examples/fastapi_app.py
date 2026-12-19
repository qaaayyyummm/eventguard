"""Run: pip install "eventguard[api]" uvicorn && uvicorn examples.fastapi_app:app
Then:  curl -X POST localhost:8000/events -H "content-type: application/json" \
            -d '{"device_id":"cam-1","seq":0,"payload":{"plate_count":3}}'
"""
from eventguard import EventGuard, SQLiteStore
from eventguard.api import create_app


def handle(event):
    print("storing", event.device_id, event.seq, event.payload)   # replace with your database write


guard = EventGuard(handle, SQLiteStore("events.db"), first_seq=0, reorder_timeout=5.0,
                   on_gap=lambda dev, a, b: print(f"GAP {dev}: {a}..{b}"))
app = create_app(guard)          # POST /events, /tick, /dead-letters/replay; GET /stats, /dead-letters, /health
