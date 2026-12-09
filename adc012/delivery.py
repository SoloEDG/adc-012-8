"""Message ownership between parser completion and consumer acknowledgement."""
from dataclasses import dataclass


@dataclass(frozen=True)
class DeliveredMessage:
    channel: int
    epoch: int
    index: int
    payload: bytes

    @property
    def identity(self):
        return self.channel, self.epoch, self.index


class Delivery:
    def __init__(self):
        self._pending = {}
        self._acknowledged = set()

    def publish(self, message: DeliveredMessage):
        if message.identity in self._pending or message.identity in self._acknowledged:
            raise ValueError("duplicate message identity")
        self._pending[message.identity] = message

    def pending(self):
        return tuple(self._pending.values())

    def acknowledge(self, identity):
        if identity in self._acknowledged:
            return False
        if identity not in self._pending:
            raise ValueError("message not pending")
        del self._pending[identity]
        self._acknowledged.add(identity)
        return True

    def cancel_epoch(self, channel: int, epoch: int):
        for identity in tuple(self._pending):
            if identity[:2] == (channel, epoch):
                del self._pending[identity]

    def export_state(self):
        return {"pending": [
            {"channel": message.channel, "epoch": message.epoch,
             "index": message.index, "payload_hex": message.payload.hex()}
            for message in self._pending.values()],
            "acknowledged": [list(identity) for identity in sorted(self._acknowledged)]}

    @classmethod
    def restore(cls, state):
        delivery = cls()
        for raw in state["pending"]:
            delivery.publish(DeliveredMessage(raw["channel"], raw["epoch"],
                                              raw["index"], bytes.fromhex(raw["payload_hex"])))
        for raw in state["acknowledged"]:
            identity = tuple(raw)
            if identity in delivery._pending or identity in delivery._acknowledged:
                raise ValueError("duplicate delivery identity in saved state")
            delivery._acknowledged.add(identity)
        return delivery
