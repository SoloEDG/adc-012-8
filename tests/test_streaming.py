"""Tests for incremental record publication (adc012.streaming).

Covers the feature contract:

* records are emitted as soon as each JSON value closes -- even when escape
  sequences (``\\"``, ``\\\\``, split ``\\uXXXX``, surrogate pairs) and
  nested objects/arrays are split across feeds or frames;
* streaming output is the same confirmed records (stable identity + value,
  same per-message order) as the one-shot complete-payload reference, for
  every wire byte cut and chunk size, over interleaved channels;
* CANCEL drops the in-flight record scanner and OPEN starts a fresh epoch so
  unfinished records never cross the cancellation boundary (checked at every
  byte cut and byte-by-byte);
* the first record is available before its own message END and before the
  all-messages-complete reference;
* peak pending byte accounting never exceeds full-payload staging.
"""

import json
import unittest

from adc012.protocol import CANCEL, END, OPEN, Frame, encode
from adc012.streaming import (
    RecordScanner,
    StreamingRecordHub,
    StreamingRecordSink,
    identity_values,
    parse_records_payload,
    reference_records,
    run_streaming,
)
from adc012.record_stream import StreamingRecordHub as AliasHub


def dumps(records, ensure_ascii=True):
    return b"".join(
        json.dumps(record, ensure_ascii=ensure_ascii, separators=(",", ":")).encode("utf-8")
        for record in records
    )


def chunk_payload(payload, cuts):
    """Split payload at absolute byte offsets; each cut is a frame boundary."""
    bounds = [0] + sorted(cut for cut in cuts if 0 < cut < len(payload)) + [len(payload)]
    return [payload[bounds[i]:bounds[i + 1]] for i in range(len(bounds) - 1)]


def keyed(records):
    return {record.identity: record.value for record in records}


TRICKY_RECORDS = [
    {"id": 1, "text": '引号"与反斜杠\\', "u": "中文😀",
     "nested": {"a": [1, {"b": [2, 3]}]}},
    {"id": 2, "text": "换行\n制表\t", "deep": {"x": {"y": [True, False, None, 3.5]}}},
    {"id": 3, "items": [{"k": "v\"q"}, {"k": "嵌套"}], "tail": "end"},
]


class RecordScannerTests(unittest.TestCase):
    def test_every_two_way_cut_and_byte_feed_matches_oneshot(self):
        for ensure_ascii in (True, False):
            payload = dumps(TRICKY_RECORDS, ensure_ascii=ensure_ascii)
            expected = parse_records_payload(payload)
            self.assertIn(b"\\" if ensure_ascii else b'"', payload)

            for cut in range(len(payload) + 1):
                scanner = RecordScanner()
                got = [item.value for item in scanner.feed(payload[:cut])]
                got += [item.value for item in scanner.feed(payload[cut:])]
                self.assertEqual(got, expected, (ensure_ascii, cut))
                self.assertTrue(scanner.at_boundary)

            scanner = RecordScanner()
            got = []
            for byte in payload:
                got.extend(item.value for item in scanner.feed(bytes((byte,))))
            self.assertEqual(got, expected)
            self.assertTrue(scanner.at_boundary)

    def test_escape_sites_are_split_in_middle_at_least_once(self):
        # The serialized ASCII form contains recognizable escape sequences;
        # cut directly inside each kind and confirm correct decoding.
        payload = dumps([{"s": 'a"b\\c\n中😀'}], ensure_ascii=True)
        sites = {
            "escaped_quote": (b'\\"', 1),    # cut after the backslash
            "escaped_slash": (b"\\\\", 1),   # cut between the two backslashes
            "unicode_escape": (b"\\u4e2d", 3),  # cut inside 中
            "surrogate": (b"\\ud83d", 4),    # cut inside the high surrogate escape
        }
        for name, (needle, delta) in sites.items():
            pos = payload.find(needle)
            self.assertGreaterEqual(pos, 0, name)
            cut = pos + delta
            scanner = RecordScanner()
            values = scanner.feed(payload[:cut]) + scanner.feed(payload[cut:])
            self.assertEqual([item.value for item in values],
                             parse_records_payload(payload), name)

    def test_concatenated_whitespace_and_scalar_values(self):
        payload = b'1 2 "x" true false null {"a": 1}{"b":[2]}'
        scanner = RecordScanner()
        values = [item.value for item in scanner.feed(payload)]
        self.assertEqual(values, [1, 2, "x", True, False, None, {"a": 1}, {"b": [2]}])
        self.assertTrue(scanner.at_boundary)

    def test_reset_discards_half_scanned_record(self):
        scanner = RecordScanner()
        scanner.feed(b'{"a": {"b": "x\\u4e')  # open object + split unicode escape
        self.assertFalse(scanner.at_boundary)
        self.assertGreater(scanner.pending_bytes, 0)
        scanner.reset()
        self.assertEqual(scanner.pending_bytes, 0)
        self.assertTrue(scanner.at_boundary)
        values = [item.value for item in scanner.feed(b'{"ok": true}')]
        self.assertEqual(values, [{"ok": True}])

    def test_record_size_limit(self):
        scanner = RecordScanner(max_record=4)
        with self.assertRaises(ValueError):
            scanner.feed(b'{"a":1}')

    def test_trailing_number_is_finalized_by_flush(self):
        # A number has no closing marker: whitespace terminates the first,
        # but the final number of a complete payload needs end-of-message.
        scanner = RecordScanner()
        got = [item.value for item in scanner.feed(b"123 456")]
        self.assertEqual(got, [123])
        self.assertEqual([item.value for item in scanner.flush()], [456])
        self.assertEqual(parse_records_payload(b"123 456"), [123, 456])

        scanner = RecordScanner()
        self.assertEqual(scanner.feed(b"1.68"), [])
        self.assertEqual(scanner.feed(b"59"), [])  # split mid-number
        self.assertEqual([item.value for item in scanner.flush()], [1.6859])

    def test_half_scanned_non_number_at_flush_is_rejected(self):
        scanner = RecordScanner()
        scanner.feed(b'{"a": [1, 2')
        with self.assertRaises(ValueError):
            scanner.flush()


class HubReferenceEquivalenceTests(unittest.TestCase):
    def build_stream(self):
        """Interleaved, multi-message stream whose frames cut through escapes
        and nested objects at deliberately chosen positions."""
        p1 = dumps(TRICKY_RECORDS, ensure_ascii=True)
        cuts1 = [
            p1.find(b'\\"') + 1,                 # inside an escaped quote
            p1.find(b"\\\\") + 1,                # between encoded backslashes
            p1.find(b"\\u4e2d") + 3,            # inside 中
            p1.find(b'{"b":[') + len(b'{"b":['),  # inside nested array
            p1.find(b'{"y":[True'), + len(b'{"y":[True'),  # deep nesting
        ]
        chunks1 = chunk_payload(p1, cuts1)

        p2 = dumps([
            {"ch": 2, "i": 0, "s": 'a"b文'},
            {"ch": 2, "i": 1, "v": [1, {"z": 2}]},
        ], ensure_ascii=True)
        chunks2 = chunk_payload(p2, [p2.find(b"\\u6587") + 2])

        p1b = dumps([{"id": 100, "again": [{"nested": "x"}]}])

        frames = [
            Frame(1, 0, chunks1[0]),
            Frame(2, 0, chunks2[0]),
        ]
        for index, chunk in enumerate(chunks1[1:], start=1):
            frames.append(Frame(1, END if index == len(chunks1) - 1 else 0, chunk))
        frames.append(Frame(2, END, chunks2[-1]))
        frames.append(Frame(1, END, p1b))
        # Channel 4: a record completes in a bare data frame before the empty
        # END that closes its epoch-0 message, then OPEN advances the epoch.
        frames.append(Frame(4, 0, b'{"epoch0": true}'))
        frames.append(Frame(4, END, b""))
        frames.append(Frame(4, OPEN))
        frames.append(Frame(4, END, b'{"epoch1": "reopened"}'))
        return b"".join(encode(frame) for frame in frames), frames

    def test_every_wire_cut_matches_one_shot_reference(self):
        data, _ = self.build_stream()
        reference = reference_records(data)
        ref_keys = keyed(reference)
        self.assertEqual(len(ref_keys), len(reference))  # identities unique

        for cut in range(len(data) + 1):
            hub = StreamingRecordHub()
            hub.feed(data[:cut])
            hub.feed(data[cut:])
            hub.finish()
            self.assertEqual(keyed(hub.records), ref_keys, f"cut {cut}")

            # Per-message order must match the reference record order.
            def by_message(records):
                grouped = {}
                for record in records:
                    grouped.setdefault(
                        (record.channel, record.epoch, record.message_index), []
                    ).append((record.record_index, record.value))
                return grouped

            self.assertEqual(by_message(hub.records), by_message(reference), cut)

    def test_byte_at_a_time_and_fixed_chunk_sizes_match(self):
        data, _ = self.build_stream()
        reference = reference_records(data)
        expected = keyed(reference)

        hub = StreamingRecordHub()
        for byte in data:
            hub.feed(bytes((byte,)))
        hub.finish()
        self.assertEqual(keyed(hub.records), expected)

        for size in (1, 2, 3, 7, 31, 64, 256):
            hub, sink = run_streaming(data, chunk_size=size)
            self.assertEqual(keyed(hub.records), expected, size)
            self.assertEqual([r.identity for r in sink.records],
                             [r.identity for r in hub.records], size)

    def test_scalar_records_with_trailing_number_match_reference(self):
        # Regression from randomized fuzzing: concatenated scalars with a
        # marker-less final number must be finalized at the END frame.
        payloads = [
            b"{}-352035false1.6859",
            b'123"x" true null -0.5',
            b'[1,2] "s" 7',
            b"6.0186-627667",
            b"1e+3-2.5E-2",
        ]
        for payload in payloads:
            data = encode(Frame(5, END, payload))
            reference = reference_records(data)
            self.assertEqual([r.value for r in reference],
                             parse_records_payload(payload))
            for cut in range(len(data) + 1):
                hub = StreamingRecordHub()
                hub.feed(data[:cut])
                hub.feed(data[cut:])
                hub.finish()
                self.assertEqual(keyed(hub.records), keyed(reference),
                                 (payload, cut))

    def test_alias_module_and_sink_protocol(self):
        data, _ = self.build_stream()
        hub = AliasHub()
        sink = StreamingRecordSink()
        for start in range(0, len(data), 31):
            for record in hub.feed(data[start:start + 31]):
                sink.accept(record)
        hub.finish()
        self.assertEqual(len(sink.records), len(reference_records(data)))
        self.assertEqual(sink.values(), [r.value for r in sink.records])


class EarlyDeliveryTests(unittest.TestCase):
    def latency_stream(self):
        """Five frames: the first record closes in frame 3 while its message's
        END is frame 5; a second channel is interleaved in between."""
        r1 = json.dumps({"id": 1, "s": "中\"q", "nested": {"a": [1, 2]}},
                        separators=(",", ":")).encode()
        r2 = json.dumps({"id": 2, "deep": {"x": [True, {"y": None}]}},
                        separators=(",", ":")).encode()
        r3 = json.dumps({"id": 3, "path": "a\\b\nc"},
                        separators=(",", ":")).encode()
        message = r1 + r2 + r3
        cut_a = r1.find(b"\\u4e2d") + 3       # inside r1's unicode escape
        cut_b = message.find(b'{"x":[') + len(b'{"x":[')  # inside r2 nesting
        m2 = json.dumps({"ch": 2, "i": 0}, separators=(",", ":")).encode() + \
            json.dumps({"ch": 2, "i": 1}, separators=(",", ":")).encode()
        m2_cut = 6  # inside the first ch2 object ({"ch":2|...), not at a boundary
        frames = [
            Frame(1, 0, message[:cut_a]),
            Frame(2, 0, m2[:m2_cut]),
            Frame(1, 0, message[cut_a:cut_b]),
            Frame(2, END, m2[m2_cut:]),
            Frame(1, END, message[cut_b:]),
        ]
        encoded = [encode(frame) for frame in frames]
        ends = []
        position = 0
        for blob in encoded:
            position += len(blob)
            ends.append(position)
        return b"".join(encoded), frames, ends

    def test_first_record_appears_before_message_end_and_reference(self):
        data, frames, ends = self.latency_stream()
        hub = StreamingRecordHub()
        counts = []
        identities = []
        for blob in (encode(frame) for frame in frames):
            emitted = hub.feed(blob)
            counts.append(len(hub.records))
            identities.extend(record.identity for record in emitted)
        hub.finish()

        # Frame-by-frame availability: nothing after F1/F2; r1 after F3;
        # channel 2's two records after F4; r2/r3 only at the ch1 END F5.
        self.assertEqual(counts, [0, 0, 1, 3, 5])
        self.assertEqual(identities, [
            (1, 0, 0, 0),       # r1 completed in F3
            (2, 0, 0, 0),       # ch2 records at F4
            (2, 0, 0, 1),
            (1, 0, 0, 1),       # r2, r3 at F5
            (1, 0, 0, 2),
        ])

        first = hub.records[0]
        self.assertEqual(first.identity, (1, 0, 0, 0))
        self.assertEqual(first.value, {"id": 1, "s": '中"q', "nested": {"a": [1, 2]}})
        # Availability offset is the end of F3 ...
        self.assertEqual(first.offset, ends[2])
        # ... strictly before channel 1's own message END frame F5 ...
        ch1_end_offset = next(end.offset for end in hub.message_ends if end.channel == 1)
        ch2_end_offset = next(end.offset for end in hub.message_ends if end.channel == 2)
        self.assertEqual(ch2_end_offset, ends[3])
        self.assertEqual(ch1_end_offset, ends[4])
        self.assertLess(first.offset, ch1_end_offset)
        # ... and before the all-messages-complete reference point (EOF).
        self.assertLess(first.offset, len(data))

        reference = reference_records(data)
        self.assertTrue(all(record.offset == len(data) for record in reference))
        self.assertEqual(keyed(hub.records), keyed(reference))

    def test_wall_clock_style_feed_order_observation(self):
        # The deterministic analogue of the benchmark's first-record timer:
        # after feeding the prefix through the completing frame the record is
        # already observable, whereas the reference needs the full stream.
        data, frames, _ = self.latency_stream()
        hub = StreamingRecordHub()
        prefix = b"".join(encode(frame) for frame in frames[:3])
        hub.feed(prefix)
        self.assertEqual(len(hub.records), 1)
        self.assertEqual(hub.records[0].offset, len(prefix))
        full_reference = reference_records(data)
        self.assertEqual(len(full_reference), 5)


class CancelBoundaryTests(unittest.TestCase):
    def cancel_stream(self):
        kept = json.dumps({"id": "kept-before-cancel",
                           "nested": {"ok": [1, 2, {"z": 3}]}},
                          separators=(",", ":")).encode()
        kept_cut = kept.find(b"[1,2,") + len(b"[1,2,")  # split nested array
        poison_full = '{"id":"discarded","s":"\\u4e2d"}'.encode()
        poison = poison_full[:poison_full.find(b"\\u4e2d") + 3]  # mid escape/object
        other = json.dumps({"channel": 2, "record": "stay", "esc": 'a"b'},
                           separators=(",", ":")).encode()
        reopened = json.dumps({"id": "after-reopen", "ok": True},
                              separators=(",", ":")).encode()
        frames = [
            Frame(3, 0, kept[:kept_cut]),
            Frame(3, 0, kept[kept_cut:]),     # complete kept record, no END yet
            Frame(3, 0, poison),              # unfinished record w/ split escape
            Frame(2, END, other),             # interleaved, untouched channel
            Frame(3, CANCEL),
            Frame(3, OPEN),
            Frame(3, END, reopened),
        ]
        return b"".join(encode(frame) for frame in frames), frames

    def test_step_by_step_cancel_resets_scanner_and_reopen_is_fresh_epoch(self):
        data, frames = self.cancel_stream()
        hub = StreamingRecordHub()
        for frame in frames:
            hub.feed(encode(frame))

        expected = [
            ((3, 0, 0, 0), {"id": "kept-before-cancel", "nested": {"ok": [1, 2, {"z": 3}]}}),
            ((2, 0, 0, 0), {"channel": 2, "record": "stay", "esc": 'a"b'}),
            ((3, 1, 0, 0), {"id": "after-reopen", "ok": True}),
        ]
        self.assertEqual([(r.identity, r.value) for r in hub.records], expected)
        hub.finish()

        # The cancellation moment itself is observable in a fresh run.
        hub2 = StreamingRecordHub()
        hub2.feed(encode(frames[0]))
        hub2.feed(encode(frames[1]))
        hub2.feed(encode(frames[2]))
        self.assertEqual(len(hub2.records), 1)           # only the complete kept one
        self.assertGreater(hub2.channel_pending_bytes(3), 0)  # poison half-record
        hub2.feed(encode(frames[4]))                     # CANCEL
        self.assertEqual(hub2.channel_pending_bytes(3), 0)
        self.assertEqual(hub2.channel_message_bytes(3), 0)
        self.assertTrue(hub2.is_closed(3))
        # The already-delivered record stays confirmed.
        self.assertEqual(hub2.records[0].identity, (3, 0, 0, 0))

    def test_data_after_cancel_before_open_is_rejected(self):
        hub = StreamingRecordHub()
        hub.feed(encode(Frame(3, CANCEL)))
        with self.assertRaises(ValueError):
            hub.feed(encode(Frame(3, END, b'{"id":"ghost"}')))
        hub.feed(encode(Frame(3, OPEN)))
        emitted = hub.feed(encode(Frame(3, END, b'{"id":"new"}')))
        self.assertEqual([r.identity for r in emitted], [(3, 1, 0, 0)])

    def test_cancel_scenario_survives_every_byte_cut_and_byte_feed(self):
        data, frames = self.cancel_stream()
        # Canonical expected projection from the step-wise run.
        canonical = StreamingRecordHub()
        for frame in frames:
            canonical.feed(encode(frame))
        expected = identity_values(canonical.records)
        self.assertEqual(len(expected), 3)

        for cut in range(len(data) + 1):
            hub = StreamingRecordHub()
            hub.feed(data[:cut])
            hub.feed(data[cut:])
            hub.finish()
            self.assertEqual(identity_values(hub.records), expected, f"cut {cut}")

        hub = StreamingRecordHub()
        for byte in data:
            hub.feed(bytes((byte,)))
        hub.finish()
        self.assertEqual(identity_values(hub.records), expected)

    def test_cancel_does_not_touch_other_channels_pending_records(self):
        hub = StreamingRecordHub()
        hub.feed(encode(Frame(1, 0, b'{"keep":')))
        hub.feed(encode(Frame(2, 0, b'{"discard":1}')))
        hub.feed(encode(Frame(2, CANCEL)))
        # Channel 1's half-record scanner state is intact and completes.
        emitted = hub.feed(encode(Frame(1, END, b'1}')))
        self.assertEqual([r.value for r in emitted], [{"keep": 1}])
        self.assertEqual(hub.channel_pending_bytes(2), 0)
        hub.finish()


class PendingStateBoundTests(unittest.TestCase):
    def test_peak_pending_bytes_never_exceeds_full_payload_staging(self):
        records = [
            {"id": i, "text": "测量数据-" + ("x" * 64) + f"-{i}",
             "nested": {"rows": [{"j": j, "tags": ["a" * 12, "b" * 12]}
                                 for j in range(6)]}}
            for i in range(48)
        ]
        message = dumps(records, ensure_ascii=True)
        # Irregular frame sizes so boundaries wander through records/escapes.
        frame_payloads = []
        position = 0
        sizes = (37, 113, 53, 211, 97)
        cycle = 0
        while position < len(message):
            size = sizes[cycle % len(sizes)]
            cycle += 1
            frame_payloads.append(message[position:position + size])
            position += size

        frames = [Frame(7, 0, chunk) for chunk in frame_payloads[:-1]]
        frames.append(Frame(7, END, frame_payloads[-1]))
        # Interleave a small unrelated channel mid-stream.
        midpoint = len(frames) // 2
        frames.insert(midpoint, Frame(8, END, b'{"small": true}'))
        data = b"".join(encode(frame) for frame in frames)

        # One-shot reference stages every complete message payload.
        from adc012.recovery import Parser
        parser = Parser()
        messages = parser.feed(data)
        parser.finish()
        full_payload_staging = sum(len(message.payload) for message in messages)
        self.assertGreater(full_payload_staging, len(message))  # includes ch8

        # Byte-by-byte streaming: sample retained pending state after each byte.
        hub = StreamingRecordHub(max_message=1 << 20)
        peak_pending = 0
        for byte in data:
            hub.feed(bytes((byte,)))
            peak_pending = max(peak_pending, hub.pending_bytes())
        hub.finish()

        self.assertEqual(len(hub.records), len(records) + 1)
        reference = keyed(reference_records(data))
        self.assertEqual(keyed(hub.records), reference)
        # The hard contract: peak pending state <= staging the full payload...
        self.assertLessEqual(peak_pending, full_payload_staging)
        # ... and in fact streaming only retains the current record/frame,
        # far below the channel's complete message payload.
        self.assertLess(peak_pending, len(message) // 4)


class MalformedInputTests(unittest.TestCase):
    def test_incomplete_record_at_end_raises_and_keeps_prior_record(self):
        hub = StreamingRecordHub()
        first = hub.feed(encode(Frame(1, 0, b'{"ok": 1}')))
        self.assertEqual([r.value for r in first], [{"ok": 1}])
        with self.assertRaises(ValueError):
            hub.feed(encode(Frame(1, END, b'{"bad":')))
        self.assertEqual([r.value for r in hub.records], [{"ok": 1}])

    def test_bad_utf8_span_raises_and_does_not_publish(self):
        hub = StreamingRecordHub()
        with self.assertRaises(UnicodeDecodeError):
            hub.feed(encode(Frame(1, END, b'{"a": "\xff"}')))
        self.assertEqual(hub.records, [])

    def test_invalid_start_byte_raises(self):
        hub = StreamingRecordHub()
        with self.assertRaises(ValueError):
            hub.feed(encode(Frame(1, END, b"x")))


if __name__ == "__main__":
    unittest.main()
