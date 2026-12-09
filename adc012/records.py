"""Completed-message record consumer; no partial-record publication."""
import json
from dataclasses import dataclass, field

from .delivery import DeliveredMessage


@dataclass
class RecordSink:
    records: list[tuple[tuple[int, int, int], object]] = field(default_factory=list)

    def accept(self, message: DeliveredMessage):
        value = json.loads(message.payload.decode("utf-8"))
        self.records.append((message.identity, value))
        return value
