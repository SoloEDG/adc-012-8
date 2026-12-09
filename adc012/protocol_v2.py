"""Versioned frames for identity-aware delivery experiments."""
from dataclasses import dataclass

MAGIC = 0xA5
HEADER_BYTES = 9
END = 1
CANCEL = 2
OPEN = 4


@dataclass(frozen=True)
class FrameV2:
    channel: int
    epoch: int
    sequence: int
    flags: int
    payload: bytes = b""


def encode(frame: FrameV2) -> bytes:
    if (not 0 <= frame.channel <= 255 or not 0 <= frame.epoch <= 65535
            or not 0 <= frame.sequence <= 65535 or frame.flags not in (0, END, CANCEL, OPEN)
            or len(frame.payload) > 65535 or
            (frame.flags in (CANCEL, OPEN) and frame.payload)):
        raise ValueError("invalid v2 frame")
    return bytes((MAGIC, frame.flags, frame.channel)) + frame.epoch.to_bytes(2, "big") + (
        frame.sequence.to_bytes(2, "big") + len(frame.payload).to_bytes(2, "big") + frame.payload)


def decode_one(buffer: bytearray):
    if not buffer:
        return None
    if buffer[0] != MAGIC:
        raise ValueError("invalid v2 frame marker")
    if len(buffer) < HEADER_BYTES:
        return None
    flags, channel = buffer[1], buffer[2]
    epoch = int.from_bytes(buffer[3:5], "big")
    sequence = int.from_bytes(buffer[5:7], "big")
    length = int.from_bytes(buffer[7:9], "big")
    if flags not in (0, END, CANCEL, OPEN) or (flags in (CANCEL, OPEN) and length):
        raise ValueError("invalid v2 header")
    if len(buffer) < HEADER_BYTES + length:
        return None
    payload = bytes(buffer[HEADER_BYTES:HEADER_BYTES + length])
    del buffer[:HEADER_BYTES + length]
    return FrameV2(channel, epoch, sequence, flags, payload)
