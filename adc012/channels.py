from dataclasses import dataclass
from .protocol import CANCEL, END, OPEN, Frame


@dataclass(frozen=True)
class Message:
    channel: int
    epoch: int
    payload: bytes


class Channels:
    def __init__(self, max_message: int = 1 << 20):
        if max_message < 1:
            raise ValueError("max_message must be positive")
        self.max_message = max_message
        self._parts = {}
        self._closed = set()
        self._epochs = {}

    def accept(self, frame: Frame):
        channel = frame.channel
        if frame.flags == CANCEL:
            self._parts.pop(channel, None)
            self._closed.add(channel)
            return None
        if frame.flags == OPEN:
            self._parts.pop(channel, None)
            self._closed.discard(channel)
            self._epochs[channel] = self._epochs.get(channel, 0) + 1
            return None
        if channel in self._closed:
            raise ValueError(f"channel {channel} is cancelled")
        part = self._parts.setdefault(channel, bytearray())
        if len(part) + len(frame.payload) > self.max_message:
            raise ValueError(f"channel {channel} message too large")
        part.extend(frame.payload)
        if frame.flags == END:
            payload = bytes(part)
            del self._parts[channel]
            return Message(channel, self._epochs.get(channel, 0), payload)
        return None

    def pending_bytes(self, channel: int) -> bytes:
        return bytes(self._parts.get(channel, b""))

    def pending_bytes_total(self) -> int:
        """Total reassembled-but-not-ENDed payload bytes across channels."""
        return sum(len(part) for part in self._parts.values())
