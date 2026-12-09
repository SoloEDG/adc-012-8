"""Observable, intentionally independent consumer side of message delivery."""
from dataclasses import dataclass, field

from .delivery import DeliveredMessage
from .session import Session


@dataclass
class ReceiptSink:
    receipts: list[tuple[tuple[int, int, int], bytes]] = field(default_factory=list)

    def accept(self, message: DeliveredMessage) -> None:
        self.receipts.append((message.identity, message.payload))

    def count(self, identity: tuple[int, int, int]) -> int:
        return sum(seen == identity for seen, _ in self.receipts)


def drain(session: Session, sink: ReceiptSink) -> int:
    count = 0
    for message in session.delivery.pending():
        sink.accept(message)
        session.delivery.acknowledge(message.identity)
        count += 1
    return count
