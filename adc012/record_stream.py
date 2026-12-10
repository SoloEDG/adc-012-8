"""Compatibility alias for :mod:`adc012.streaming`.

The streaming-record capability lives in :mod:`adc012.streaming`; this module
re-exports its public surface so ``from adc012.record_stream import ...`` also
works.
"""

from .streaming import (
    JsonRecord,
    MessageEnd,
    RecordScanner,
    StreamRecord,
    StreamingRecordHub,
    StreamingRecordSink,
    identity_values,
    parse_records_payload,
    reference_records,
    run_streaming,
)

__all__ = [
    "JsonRecord",
    "MessageEnd",
    "RecordScanner",
    "StreamRecord",
    "StreamingRecordHub",
    "StreamingRecordSink",
    "identity_values",
    "parse_records_payload",
    "reference_records",
    "run_streaming",
]
