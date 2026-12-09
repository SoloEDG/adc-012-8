import json
import statistics
import time
import tracemalloc
from adc012.interleave import fixture
from adc012.recovery import Parser


def main():
    data = fixture() * 1000
    timings = []
    tracemalloc.start()
    for _ in range(7):
        parser = Parser()
        start = time.perf_counter()
        count = 0
        for offset in range(0, len(data), 31):
            count += len(parser.feed(data[offset:offset + 31]))
        parser.finish()
        timings.append((time.perf_counter() - start) * 1000)
    peak = tracemalloc.get_traced_memory()[1]
    tracemalloc.stop()
    print(json.dumps({"input_bytes": len(data), "messages": count,
                      "median_ms": statistics.median(timings[1:]),
                      "peak_traced_bytes": peak, "runs_ms": timings}, indent=2))


if __name__ == "__main__":
    main()
