import unittest

from adc012.consumer import ReceiptSink, drain
from adc012.delivery import DeliveredMessage
from adc012.session import Session


class ConsumerTest(unittest.TestCase):
    def test_independent_sink_and_ack_window_is_observable(self):
        session = Session()
        message = DeliveredMessage(3, 1, 0, b"once")
        session.delivery.publish(message)
        before_ack = session.export_state()
        sink = ReceiptSink()
        self.assertEqual(drain(session, sink), 1)
        self.assertEqual(sink.count(message.identity), 1)
        recovered = Session.restore(before_ack)
        self.assertEqual(drain(recovered, sink), 1)
        self.assertEqual(sink.count(message.identity), 2)

    def test_drained_state_has_no_pending_receipts(self):
        session = Session()
        session.delivery.publish(DeliveredMessage(1, 1, 0, b"ok"))
        sink = ReceiptSink()
        self.assertEqual(drain(session, sink), 1)
        self.assertEqual(drain(session, sink), 0)
