"""Validated normalized feed message."""
from dataclasses import dataclass
from typing import Any

@dataclass(frozen=True, slots=True)
class FeedMessage:
    message_id: str
    event_key: str
    event_type: str
    payload: dict[str, Any]

    def __post_init__(self):
        if not self.message_id or not self.message_id.strip():
            raise ValueError("message_id is required")
        if not self.event_key or not self.event_key.strip():
            raise ValueError("event_key is required")
        if not self.event_type or not self.event_type.strip():
            raise ValueError("event_type is required")
        if not isinstance(self.payload, dict):
            raise ValueError("payload must be an object")

@dataclass(frozen=True, slots=True)
class FeedBatch:
    messages: list[FeedMessage]
    cursor: int | str
