from dataclasses import dataclass

END = 1
CANCEL = 2
OPEN = 4
HEADER_BYTES = 4


@dataclass(frozen=True)
class Frame:
    channel: int
    flags: int
    payload: bytes = b""


def encode(frame: Frame) -> bytes:
    if not 0 <= frame.channel <= 255 or frame.flags not in (0, END, CANCEL, OPEN):
        raise ValueError("invalid channel or flags")
    if len(frame.payload) > 65535 or (frame.flags in (CANCEL, OPEN) and frame.payload):
        raise ValueError("invalid payload")
    return bytes((frame.flags, frame.channel)) + len(frame.payload).to_bytes(2, "big") + frame.payload


def decode_one(buffer: bytearray):
    if len(buffer) < HEADER_BYTES:
        return None
    flags, channel = buffer[0], buffer[1]
    length = int.from_bytes(buffer[2:4], "big")
    if flags not in (0, END, CANCEL, OPEN) or (flags in (CANCEL, OPEN) and length):
        raise ValueError("invalid frame header")
    if len(buffer) < HEADER_BYTES + length:
        return None
    payload = bytes(buffer[HEADER_BYTES:HEADER_BYTES + length])
    del buffer[:HEADER_BYTES + length]
    return Frame(channel, flags, payload)
