from .protocol import CANCEL, END, OPEN, Frame, encode


def fixture() -> bytes:
    return b"".join(map(encode, (
        Frame(1, 0, b"hello "),
        Frame(2, 0, b"good"),
        Frame(1, END, b"world"),
        Frame(2, CANCEL),
        Frame(3, 0, b"stay"),
        Frame(2, OPEN),
        Frame(2, END, b"again"),
        Frame(3, END, b" here"),
    )))
