import unittest
from adc012.interleave import fixture
from adc012.protocol import CANCEL, END, Frame, encode
from adc012.recovery import Parser
from adc012.validation import cut_matrix, parse_with_chunks


class ParserTests(unittest.TestCase):
    def test_every_single_cut_and_byte_cut(self):
        data = fixture()
        expected = cut_matrix(data)
        self.assertEqual([(x.channel, x.payload) for x in expected],
                         [(1, b"hello world"), (2, b"again"), (3, b"stay here")])
        self.assertEqual(parse_with_chunks(data, (1,) * len(data)), expected)

    def test_cancel_does_not_clear_other_channel(self):
        parser = Parser()
        parser.feed(encode(Frame(1, 0, b"kept")) + encode(Frame(2, 0, b"discard")))
        parser.feed(encode(Frame(2, CANCEL)))
        self.assertEqual(parser.channels.pending_bytes(1), b"kept")
        self.assertEqual(parser.feed(encode(Frame(1, END, b"!")))[0].payload, b"kept!")

    def test_truncated_and_cancelled_channel(self):
        parser = Parser()
        parser.feed(encode(Frame(2, CANCEL)))
        with self.assertRaises(ValueError):
            parser.feed(encode(Frame(2, END, b"no")))
        partial = Parser()
        partial.feed(encode(Frame(1, END, b"x"))[:-1])
        with self.assertRaises(ValueError):
            partial.finish()

    def test_message_limit(self):
        parser = Parser(max_message=3)
        parser.feed(encode(Frame(1, 0, b"abc")))
        with self.assertRaises(ValueError):
            parser.feed(encode(Frame(1, END, b"d")))


if __name__ == "__main__":
    unittest.main()
