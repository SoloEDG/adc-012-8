from .recovery import Parser


def parse_with_chunks(data: bytes, sizes: tuple[int, ...]):
    if any(size < 0 for size in sizes) or sum(sizes) != len(data):
        raise ValueError("chunk sizes must cover input exactly")
    parser = Parser()
    result = []
    offset = 0
    for size in sizes:
        result.extend(parser.feed(data[offset:offset + size]))
        offset += size
    parser.finish()
    return tuple(result)


def cut_matrix(data: bytes):
    expected = parse_with_chunks(data, (len(data),))
    for cut in range(len(data) + 1):
        actual = parse_with_chunks(data, (cut, len(data) - cut))
        if actual != expected:
            raise AssertionError(f"first unequal cut: {cut}")
    return expected
