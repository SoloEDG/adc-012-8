import unittest

from adc012.protocol_v2 import CANCEL, END, OPEN, FrameV2, encode
from adc012.session import Session


class SessionTests(unittest.TestCase):
    def test_any_single_cut_and_channel_isolation(self):
        stream = b"".join(map(encode, (
            FrameV2(1, 1, 0, OPEN), FrameV2(2, 1, 0, OPEN),
            FrameV2(1, 1, 0, 0, b"left"),
            FrameV2(2, 1, 0, END, b"right"),
            FrameV2(1, 1, 1, END, b"-done"),
        )))
        for cut in range(len(stream) + 1):
            session = Session()
            session.feed(stream[:cut])
            result = session.feed(stream[cut:])
            self.assertEqual(tuple(item.payload for item in result), (b"right", b"left-done"))
            session.finish()

    def test_duplicate_frame_and_cancel_only_one_channel(self):
        session = Session()
        a_open = encode(FrameV2(1, 1, 0, OPEN))
        b_open = encode(FrameV2(2, 1, 0, OPEN))
        a_data = encode(FrameV2(1, 1, 0, END, b"a"))
        b_data = encode(FrameV2(2, 1, 0, END, b"b"))
        session.feed(a_open + b_open + a_data + b_data + a_data)
        self.assertEqual(len(session.delivery.pending()), 2)
        session.feed(encode(FrameV2(1, 1, 1, CANCEL)))
        self.assertEqual(tuple(item.payload for item in session.delivery.pending()), (b"b",))
        self.assertTrue(session.delivery.acknowledge((2, 1, 0)))
        self.assertFalse(session.delivery.acknowledge((2, 1, 0)))

    def test_reopen_rejects_old_epoch_and_conflicting_retry(self):
        session = Session()
        session.feed(encode(FrameV2(1, 1, 0, OPEN)) + encode(FrameV2(1, 1, 0, 0, b"old")))
        with self.assertRaises(ValueError):
            session.feed(encode(FrameV2(1, 1, 0, 0, b"changed")))
        session.feed(encode(FrameV2(1, 2, 0, OPEN)))
        session.feed(encode(FrameV2(1, 1, 1, END, b"late")))
        self.assertEqual(session.delivery.pending(), ())

    def test_empty_unfinished_message_is_not_complete(self):
        session = Session()
        session.feed(encode(FrameV2(1, 1, 0, OPEN)) + encode(FrameV2(1, 1, 0, 0, b"")))
        with self.assertRaises(ValueError):
            session.finish()

    def test_restore_at_every_byte_boundary_keeps_pending_and_partial_channels(self):
        stream = b"".join(map(encode, (
            FrameV2(1, 1, 0, OPEN), FrameV2(2, 1, 0, OPEN),
            FrameV2(1, 1, 0, 0, b"partial"),
            FrameV2(2, 1, 0, END, b"ready"),
            FrameV2(1, 1, 1, END, b"-done"),
        )))
        for cut in range(len(stream) + 1):
            session = Session()
            session.feed(stream[:cut])
            restored = Session.restore(session.export_state())
            result = restored.feed(stream[cut:])
            self.assertEqual(tuple(item.payload for item in result),
                             (b"ready", b"partial-done"), cut)
            restored.finish()

    def test_restore_keeps_acknowledgement_and_cancel_isolation(self):
        session = Session()
        session.feed(b"".join(map(encode, (
            FrameV2(1, 1, 0, OPEN), FrameV2(2, 1, 0, OPEN),
            FrameV2(1, 1, 0, END, b"old"),
            FrameV2(2, 1, 0, 0, b"keep"),
        ))))
        session.delivery.acknowledge((1, 1, 0))
        restored = Session.restore(session.export_state())
        self.assertFalse(restored.delivery.acknowledge((1, 1, 0)))
        restored.feed(encode(FrameV2(1, 1, 1, CANCEL)) +
                      encode(FrameV2(1, 2, 0, OPEN)) +
                      encode(FrameV2(2, 1, 1, END, b"-done")))
        self.assertEqual(tuple(item.payload for item in restored.delivery.pending()),
                         (b"keep-done",))


if __name__ == "__main__":
    unittest.main()
