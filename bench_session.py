import json
import statistics
import time
import tracemalloc

from adc012.protocol_v2 import END, OPEN, FrameV2, encode
from adc012.session import Session


def fixture():
    frames = [FrameV2(1, 1, 0, OPEN), FrameV2(2, 1, 0, OPEN)]
    for index in range(200):
        frames.append(FrameV2(1, 1, index, END, f"one-{index}".encode()))
        frames.append(FrameV2(2, 1, index, END, f"two-{index}".encode()))
    return b"".join(encode(frame) for frame in frames)


def run(data, checkpoint):
    session = Session()
    snapshot_bytes = 0
    if checkpoint:
        midpoint = len(data) // 2
        for offset in range(0, midpoint, 31):
            session.feed(data[offset:min(offset + 31, midpoint)])
        saved = session.export_state()
        snapshot_bytes = len(saved.encode())
        session = Session.restore(saved)
        remainder = data[midpoint:]
    else:
        remainder = data
    for offset in range(0, len(remainder), 31):
        session.feed(remainder[offset:offset + 31])
    session.finish()
    return tuple(item.payload for item in session.delivery.pending()), snapshot_bytes


def main():
    data = fixture()
    expected, _ = run(data, False)
    results = {}
    for name, checkpoint in (("continuous", False), ("restored", True)):
        timings = []
        snapshot_bytes = 0
        tracemalloc.start()
        for _ in range(7):
            start = time.perf_counter()
            output, snapshot_bytes = run(data, checkpoint)
            timings.append((time.perf_counter() - start) * 1000)
            assert output == expected
        peak = tracemalloc.get_traced_memory()[1]
        tracemalloc.stop()
        results[name] = {"median_ms": statistics.median(timings[1:]),
                         "peak_traced_bytes": peak, "snapshot_bytes": snapshot_bytes,
                         "runs_ms": timings}
    print(json.dumps({"input_bytes": len(data), "messages": len(expected),
                      "results": results}, indent=2))


if __name__ == "__main__":
    main()
