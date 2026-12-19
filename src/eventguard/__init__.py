"""EventGuard: reliable ingestion for unreliable device events."""
from .chaos import ChaosReport, make_stream, run_chaos
from .guard import EventGuard
from .models import (BUFFERED, DEAD_LETTERED, DROPPED_LATE, DUPLICATE, PROCESSED, Event, Outcome)
from .stores import MemoryStore, SQLiteStore

__version__ = "0.1.0"
__all__ = [
    "BUFFERED", "ChaosReport", "DEAD_LETTERED", "DROPPED_LATE", "DUPLICATE", "Event", "EventGuard",
    "MemoryStore", "Outcome", "PROCESSED", "SQLiteStore", "make_stream", "run_chaos",
]
