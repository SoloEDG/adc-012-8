from .channels import Channels
from .protocol import decode_one


class Parser:
    def __init__(self, max_message: int = 1 << 20):
        self._bytes = bytearray()
        self.channels = Channels(max_message)

    def feed(self, chunk: bytes):
        self._bytes.extend(chunk)
        messages = []
        while True:
            frame = decode_one(self._bytes)
            if frame is None:
                break
            message = self.channels.accept(frame)
            if message is not None:
                messages.append(message)
        return tuple(messages)

    def finish(self):
        if self._bytes:
            raise ValueError("truncated frame")
