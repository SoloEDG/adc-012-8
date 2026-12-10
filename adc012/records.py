"""Completed-message record consumer; no partial-record publication.

To publish records as soon as each JSON value closes -- before the enclosing
message's END frame, with per-channel cancel/reopen boundaries -- use
:mod:`adc012.streaming` (``StreamingRecordHub`` and ``RecordScanner``).
"""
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
