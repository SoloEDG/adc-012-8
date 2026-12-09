import unittest

from adc012.delivery import DeliveredMessage
from adc012.records import RecordSink


class RecordSinkTest(unittest.TestCase):
    def test_completed_payload_and_identity(self):
        sink = RecordSink()
        message = DeliveredMessage(2, 1, 4, '{"name":"测量","v":[1,2]}'.encode())
        self.assertEqual(sink.accept(message), {"name": "测量", "v": [1, 2]})
        self.assertEqual(sink.records[0][0], (2, 1, 4))

    def test_invalid_payload_does_not_publish_record(self):
        sink = RecordSink()
        with self.assertRaises(UnicodeDecodeError):
            sink.accept(DeliveredMessage(2, 1, 4, b"\xff"))
        self.assertEqual(sink.records, [])
