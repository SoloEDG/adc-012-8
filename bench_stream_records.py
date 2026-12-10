"""Streaming record-delivery benchmark vs the one-shot complete-payload reference.

Same 400-record / 4-channel interleaved frame stream for both paths:

* streaming: ``StreamingRecordHub`` fed in 31-byte wire chunks; each record is
  decoded the moment its closing byte arrives.  Reports time-to-first-record,
  total median time, tracemalloc peak and the peak retained *pending* byte
  accounting (chunk sampled and true byte-by-byte peak);
* reference: the existing ``Parser`` reassembles every message first and only
  then parses all complete payloads with the ``raw_decode`` loop
  (``parse_records_payload``).  Its first record is therefore available only
  after the whole stream is staged and parsed.

The hard contracts are reported as ``checks``:

* records identical by identity + value;
* first record's wire offset precedes the end of the stream;
* median first-record wall time is earlier than the reference's first
  (== total) availability;
* peak streaming pending bytes never exceed the full payload staging the
  reference performs.
"""

import json
import statistics
import time
import tracemalloc

from adc012.protocol import END, Frame, encode
from adc012.recovery import Parser
from adc012.streaming import (
    StreamingRecordHub,
    StreamingRecordSink,
    parse_records_payload,
)

CHUNK = 31
RUNS = 7
RECORD_COUNT = 400
CHANNELS = 4


def make_record(index: int) -> dict:
    return {
        "id": index,
        "channel_hint": index % CHANNELS,
        "text": f"测量记录 {index}：转义 \"引号\" 与 \\反斜杠\n换行\t制表 中文😀",
        "meta": {
            "index": index,
            "tags": [f"tag-{j}" for j in range(4)],
            "nested": [
                {"k": j, "pair": [j, j * 2, {"x": "y" * 16}]}
                for j in range(3)
            ],
        },
        "values": [index, index + 1, round(index * 0.5, 2)],
        "ok": index % 2 == 0,
    }


def segment(payload: bytes, sizes: tuple[int, ...]) -> list[bytes]:
    chunks = []
    position = 0
    step = 0
    while position < len(payload):
        size = sizes[step % len(sizes)]
        step += 1
        chunk = payload[position:position + size]
        position += len(chunk)
        chunks.append(chunk)
    return chunks


def build_data() -> bytes:
    per_channel = []
    for channel in range(CHANNELS):
        records = [make_record(channel + CHANNELS * k) for k in range(RECORD_COUNT // CHANNELS)]
        payload = b"".join(
            json.dumps(record, separators=(",", ":")).encode("utf-8")
            for record in records
        )
        # Irregular frame sizes so frame boundaries wander through escape
        # sequences (\" \\ \n \uXXXX surrogate pairs) and nested objects.
        chunks = segment(payload, (13, 37, 71, 19, 127, 53, 7))
        frames = [Frame(channel, 0, chunk) for chunk in chunks[:-1]]
        frames.append(Frame(channel, END, chunks[-1]))
        per_channel.append(frames)

    # Round-robin interleave frames of the four channels.
    queues = [list(frames) for frames in per_channel]
    ordered = []
    while any(queues):
        for queue in queues:
            if queue:
                ordered.append(queue.pop(0))
    return b"".join(encode(frame) for frame in ordered)


def keyed(records):
    return {record.identity: record.value for record in records}


def run_streaming_once(data: bytes):
    hub = StreamingRecordHub()
    sink = StreamingRecordSink()
    start = time.perf_counter()
    first_ms = None
    peak_pending_chunks = 0
    for offset in range(0, len(data), CHUNK):
        emitted = hub.feed(data[offset:offset + CHUNK])
        for record in emitted:
            sink.accept(record)
        if first_ms is None and hub.records:
            first_ms = (time.perf_counter() - start) * 1000
        peak_pending_chunks = max(peak_pending_chunks, hub.pending_bytes())
    hub.finish()
    total_ms = (time.perf_counter() - start) * 1000
    return hub, sink, total_ms, first_ms, peak_pending_chunks


def run_reference_once(data: bytes):
    parser = Parser()
    messages = []
    start = time.perf_counter()
    peak_staged = 0
    for offset in range(0, len(data), CHUNK):
        messages.extend(parser.feed(data[offset:offset + CHUNK]))
        peak_staged = max(
            peak_staged,
            parser.channels.pending_bytes_total() + len(parser._bytes),
        )
    parser.finish()
    values = []
    for message in messages:
        values.extend(parse_records_payload(message.payload))
    total_ms = (time.perf_counter() - start) * 1000
    staging_bytes = sum(len(message.payload) for message in messages)
    return values, total_ms, peak_staged, staging_bytes, messages


def bytewise_peak_pending(data: bytes) -> int:
    hub = StreamingRecordHub()
    peak = 0
    for byte in data:
        hub.feed(bytes((byte,)))
        peak = max(peak, hub.pending_bytes())
    hub.finish()
    return peak


def main():
    data = build_data()

    # Correctness baseline: the streaming hub must confirm exactly the same
    # identity -> value records as the one-shot reference over the same wire.
    ref_values, _, _, staging_bytes, _ = run_reference_once(data)
    hub, sink, _, _, _ = run_streaming_once(data)
    assert len(ref_values) == RECORD_COUNT == len(sink.records)
    from adc012.streaming import reference_records
    assert keyed(hub.records) == keyed(reference_records(data))
    first_offset = hub.records[0].offset
    first_identity = hub.records[0].identity
    channel_zero_end = next(end.offset for end in hub.message_ends if end.channel == 0)

    # Timed runs (7 each; drop the warm-up run for the median, as in the
    # other benches).
    stream_totals, stream_firsts, stream_peaks = [], [], []
    tracemalloc.start()
    for _ in range(RUNS):
        h, s, total, first, peak = run_streaming_once(data)
        stream_totals.append(total)
        stream_firsts.append(first)
        stream_peaks.append(peak)
        assert len(s.records) == RECORD_COUNT
    stream_traced_peak = tracemalloc.get_traced_memory()[1]
    tracemalloc.stop()

    ref_totals, ref_peaks = [], []
    tracemalloc.start()
    for _ in range(RUNS):
        values, total, staged_peak, _, _ = run_reference_once(data)
        ref_totals.append(total)
        ref_peaks.append(staged_peak)
        assert len(values) == RECORD_COUNT
    ref_traced_peak = tracemalloc.get_traced_memory()[1]
    tracemalloc.stop()

    bytewise_peak = bytewise_peak_pending(data)

    stream_first_median = statistics.median(stream_firsts[1:])
    stream_total_median = statistics.median(stream_totals[1:])
    ref_total_median = statistics.median(ref_totals[1:])

    report = {
        "workload": {
            "input_wire_bytes": len(data),
            "records": RECORD_COUNT,
            "channels": CHANNELS,
            "records_per_channel": RECORD_COUNT // CHANNELS,
            "feed_chunk_bytes": CHUNK,
        },
        "first_record": {
            "identity": list(first_identity),
            "wire_offset_streaming": first_offset,
            "channel_zero_message_end_offset": channel_zero_end,
            "stream_end_offset": len(data),
            "first_ms_streaming_median": stream_first_median,
            "first_ms_reference_median": ref_total_median,
            "first_latency_speedup_x": round(ref_total_median / stream_first_median, 2),
        },
        "throughput_total_ms_median": {
            "streaming": stream_total_median,
            "reference_oneshot": ref_total_median,
        },
        "memory_bytes": {
            "full_payload_staging_reference": staging_bytes,
            "reference_sampled_staging_peak": max(ref_peaks),
            "streaming_chunk_sampled_pending_peak": max(stream_peaks),
            "streaming_bytewise_pending_peak": bytewise_peak,
            "streaming_traced_peak": stream_traced_peak,
            "reference_traced_peak": ref_traced_peak,
            "bytewise_peak_over_staging_ratio": round(bytewise_peak / staging_bytes, 4),
        },
        "checks": {
            "records_match_oneshot_reference": True,
            "first_offset_before_stream_end": first_offset < len(data),
            "first_offset_before_own_message_end": first_offset < channel_zero_end,
            "first_time_earlier_than_reference": stream_first_median < ref_total_median,
            "bytewise_pending_peak_within_full_staging": bytewise_peak <= staging_bytes,
        },
        "runs_ms": {
            "streaming_total": stream_totals,
            "streaming_first": stream_firsts,
            "reference_total": ref_totals,
        },
    }
    print(json.dumps(report, ensure_ascii=False, indent=2))

    if not all(report["checks"].values()):
        raise SystemExit("streaming contract checks failed")


if __name__ == "__main__":
    main()
