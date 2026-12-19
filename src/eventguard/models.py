"""Event and outcome types."""
from __future__ import annotations

import hashlib
import json
from dataclasses import asdict, dataclass
from typing import Any, Dict, Optional

PROCESSED = "processed"
DUPLICATE = "duplicate"
BUFFERED = "buffered"
DEAD_LETTERED = "dead_lettered"
DROPPED_LATE = "dropped_late"


@dataclass(frozen=True)
class Event:
    device_id: str
    payload: Any = None
    type: str = "event"
    seq: Optional[int] = None      # per-device sequence number, if the device provides one
    event_id: Optional[str] = None  # idempotency key, if the device provides one
    ts: Optional[float] = None

    def key(self) -> str:
        """Idempotency key: the device's event_id, else a stable hash of the content."""
        if self.event_id:
            return f"{self.device_id}:{self.event_id}"
        body = json.dumps(
            [self.device_id, self.seq, self.ts, self.type, self.payload],
            sort_keys=True, separators=(",", ":"), default=str,
        )
        return "h:" + hashlib.sha256(body.encode("utf-8")).hexdigest()

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "Event":
        return cls(**data)


@dataclass
class Outcome:
    event: Event
    status: str
    attempts: int = 0
    error: Optional[str] = None
    late: bool = False
