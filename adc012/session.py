"""Interleaved per-channel reassembly with versioned frame identities."""
import json
from dataclasses import dataclass, field
from hashlib import sha256

from .delivery import DeliveredMessage, Delivery
from .protocol_v2 import CANCEL, END, OPEN, FrameV2, decode_one


@dataclass
class Channel:
    epoch: int
    next_sequence: int = 0
    next_message: int = 0
    closed: bool = False
    partial: bytearray = field(default_factory=bytearray)
    unfinished: bool = False
    seen: dict[int, str] = field(default_factory=dict)


class Session:
    def __init__(self, max_message: int = 1 << 20):
        self.max_message = max_message
        self._buffer = bytearray()
        self._channels: dict[int, Channel] = {}
        self.delivery = Delivery()

    def _accept(self, frame: FrameV2):
        channel = self._channels.get(frame.channel)
        if frame.flags == OPEN:
            if frame.sequence != 0 or (channel is not None and frame.epoch <= channel.epoch):
                raise ValueError("reopen must advance epoch")
            self._channels[frame.channel] = Channel(frame.epoch)
            return
        if channel is None or frame.epoch > channel.epoch:
            raise ValueError("channel epoch not open")
        if frame.epoch < channel.epoch:
            return  # Late frame from an already replaced epoch.
        if channel.closed:
            raise ValueError("channel closed")
        if frame.flags == CANCEL:
            if frame.sequence != channel.next_sequence:
                raise ValueError("cancel sequence gap")
            channel.partial.clear()
            channel.unfinished = False
            channel.closed = True
            self.delivery.cancel_epoch(frame.channel, frame.epoch)
            return
        digest = sha256(frame.payload + bytes((frame.flags,))).hexdigest()
        if frame.sequence < channel.next_sequence:
            if channel.seen.get(frame.sequence) != digest:
                raise ValueError("conflicting replay")
            return
        if frame.sequence != channel.next_sequence:
            raise ValueError("frame sequence gap")
        if len(channel.partial) + len(frame.payload) > self.max_message:
            raise ValueError("message too large")
        channel.partial.extend(frame.payload)
        channel.unfinished = True
        channel.seen[frame.sequence] = digest
        channel.next_sequence += 1
        if frame.flags == END:
            self.delivery.publish(DeliveredMessage(frame.channel, frame.epoch,
                                                   channel.next_message, bytes(channel.partial)))
            channel.next_message += 1
            channel.partial.clear()
            channel.unfinished = False

    def feed(self, chunk: bytes):
        self._buffer.extend(chunk)
        while True:
            frame = decode_one(self._buffer)
            if frame is None:
                break
            self._accept(frame)
        return self.delivery.pending()

    def finish(self):
        if self._buffer or any(channel.unfinished for channel in self._channels.values()):
            raise ValueError("incomplete v2 stream")

    def export_state(self) -> str:
        state = {"version": 1, "max_message": self.max_message,
                 "buffer_hex": self._buffer.hex(),
                 "channels": {str(number): {
                     "epoch": channel.epoch, "next_sequence": channel.next_sequence,
                     "next_message": channel.next_message, "closed": channel.closed,
                     "partial_hex": channel.partial.hex(), "unfinished": channel.unfinished,
                     "seen": channel.seen}
                     for number, channel in self._channels.items()},
                 "delivery": self.delivery.export_state()}
        return json.dumps(state, sort_keys=True, separators=(",", ":"))

    @classmethod
    def restore(cls, body: str):
        state = json.loads(body)
        if state.get("version") != 1 or not isinstance(state.get("max_message"), int) \
                or state["max_message"] < 1:
            raise ValueError("unsupported or invalid session state")
        session = cls(state["max_message"])
        session._buffer = bytearray.fromhex(state["buffer_hex"])
        for number, raw in state["channels"].items():
            partial = bytearray.fromhex(raw["partial_hex"])
            if len(partial) > session.max_message or (not raw["unfinished"] and partial):
                raise ValueError("invalid partial channel state")
            session._channels[int(number)] = Channel(
                raw["epoch"], raw["next_sequence"], raw["next_message"], raw["closed"],
                partial, raw["unfinished"], {int(k): v for k, v in raw["seen"].items()})
        session.delivery = Delivery.restore(state["delivery"])
        return session
