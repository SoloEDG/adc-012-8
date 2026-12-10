"""Runnable walkthrough of incremental record delivery and cancel boundaries.

Run from the project root::

    python3 -m adc012.stream_demo

It replays two small crafted streams:

1. a message whose first record contains an escape sequence and nested objects
   split across frames, interleaved with a second channel -- showing the first
   record becoming available before the enclosing END frame;
2. a CANCEL + OPEN sequence where a half-built record (split ``\\uXXXX``
   escape, open object) must disappear with the cancellation and the reopened
   epoch must parse cleanly.

Every property is additionally asserted in ``tests/test_streaming.py`` and
measured at scale by ``bench_stream_records.py``.
"""

import json

from .protocol import CANCEL, END, OPEN, Frame, encode
from .streaming import (
    StreamingRecordHub,
    identity_values,
    reference_records,
)


def latency_demo():
    r1 = json.dumps({"id": 1, "s": "中\"q", "nested": {"a": [1, 2]}},
                    separators=(",", ":")).encode()
    r2 = json.dumps({"id": 2, "deep": {"x": [True, {"y": None}]}},
                    separators=(",", ":")).encode()
    r3 = json.dumps({"id": 3, "path": "a\\b\nc"}, separators=(",", ":")).encode()
    message = r1 + r2 + r3
    cut_a = r1.find(b"\\u4e2d") + 3
    cut_b = message.find(b'{"x":[') + len(b'{"x":[')
    ch2_a = b'{"ch":2,"i":0'
    ch2_b = b'}' + json.dumps({"ch": 2, "i": 1}, separators=(",", ":")).encode()
    frames = [
        Frame(1, 0, message[:cut_a]),
        Frame(2, 0, ch2_a),
        Frame(1, 0, message[cut_a:cut_b]),
        Frame(2, END, ch2_b),
        Frame(1, END, message[cut_b:]),
    ]
    data = b"".join(encode(frame) for frame in frames)

    hub = StreamingRecordHub()
    trace = []
    for index, frame in enumerate(frames):
        emitted = hub.feed(encode(frame))
        trace.append({
            "frame": index,
            "channel": frame.channel,
            "flags": frame.flags,
            "payload_bytes": len(frame.payload),
            "records_now": [
                {"identity": list(record.identity), "value": record.value,
                 "offset": record.offset}
                for record in emitted
            ],
        })
    hub.finish()
    reference = reference_records(data)
    return {
        "name": "cross-frame escapes + nested objects, interleaved channels",
        "wire_bytes": len(data),
        "frame_trace": trace,
        "streaming_records": identity_values(hub.records),
        "reference_records": identity_values(reference),
        "same_confirmed_records": {r.identity: r.value for r in hub.records}
        == {r.identity: r.value for r in reference},
        "first_record_offset": hub.records[0].offset,
        "first_record_available_before_eof": hub.records[0].offset < len(data),
        "ch1_end_offset": next(e.offset for e in hub.message_ends if e.channel == 1),
    }


def cancel_demo():
    kept = json.dumps({"id": "kept", "nested": {"ok": [1, 2, {"z": 3}]}},
                      separators=(",", ":")).encode()
    kept_cut = kept.find(b"[1,2,") + len(b"[1,2,")
    poison = '{"id":"discarded","s":"\\u4e2d"}'.encode()
    poison = poison[:poison.find(b"\\u4e2d") + 3]
    other = json.dumps({"channel": 2, "esc": 'a"b'}, separators=(",", ":")).encode()
    reopened = json.dumps({"id": "after-reopen", "ok": True},
                          separators=(",", ":")).encode()
    frames = [
        Frame(3, 0, kept[:kept_cut]),
        Frame(3, 0, kept[kept_cut:]),
        Frame(3, 0, poison),
        Frame(2, END, other),
        Frame(3, CANCEL),
        Frame(3, OPEN),
        Frame(3, END, reopened),
    ]
    data = b"".join(encode(frame) for frame in frames)

    hub = StreamingRecordHub()
    events = []
    for index, frame in enumerate(frames):
        before_pending = hub.channel_pending_bytes(frame.channel)
        emitted = hub.feed(encode(frame))
        events.append({
            "frame": index,
            "channel": frame.channel,
            "flags": frame.flags,
            "pending_before_bytes": before_pending,
            "pending_after_bytes": hub.channel_pending_bytes(frame.channel),
            "closed_after": hub.is_closed(frame.channel),
            "delivered": [{"identity": list(r.identity), "value": r.value}
                          for r in emitted],
        })
    hub.finish()

    # Replay at every two-way byte cut to prove the boundary invariant.
    canonical = identity_values(hub.records)
    cuts_ok = True
    for cut in range(len(data) + 1):
        probe = StreamingRecordHub()
        probe.feed(data[:cut])
        probe.feed(data[cut:])
        probe.finish()
        if identity_values(probe.records) != canonical:
            cuts_ok = False
            break
    bytewise = StreamingRecordHub()
    for byte in data:
        bytewise.feed(bytes((byte,)))
    bytewise.finish()

    return {
        "name": "cancel + reopen boundary with a half record split in an escape",
        "wire_bytes": len(data),
        "events": events,
        "final_records": [{"identity": list(r.identity), "value": r.value}
                          for r in hub.records],
        "discarded_record_id_absent": all(
            r.value.get("id") != "discarded" for r in hub.records
        ),
        "all_byte_cuts_match": cuts_ok,
        "bytewise_feed_matches": identity_values(bytewise.records) == canonical,
    }


def main():
    report = {"latency_demo": latency_demo(), "cancel_demo": cancel_demo()}
    print(json.dumps(report, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
