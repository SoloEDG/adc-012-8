import json
import statistics
import time
import tracemalloc

from adc012.delivery import DeliveredMessage
from adc012.records import RecordSink


def main():
    messages = tuple(DeliveredMessage(i % 8, 1, i // 8,
                                      json.dumps({"id": i, "text": "测量", "v": [i, i + 1]}).encode())
                     for i in range(400))
    timings = []
    tracemalloc.start()
    for _ in range(7):
        sink = RecordSink()
        start = time.perf_counter()
        for message in messages:
            sink.accept(message)
        timings.append((time.perf_counter() - start) * 1000)
        assert len(sink.records) == len(messages)
    peak = tracemalloc.get_traced_memory()[1]
    tracemalloc.stop()
    print(json.dumps({"messages": len(messages),
                      "median_ms": statistics.median(timings[1:]),
                      "peak_traced_bytes": peak, "runs_ms": timings}, indent=2))


if __name__ == "__main__":
    main()
