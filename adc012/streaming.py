"""Incremental, record-at-a-time delivery over the v1 frame multiplexer.

The classical chain (``recovery.Parser`` + ``records.RecordSink``) only knows
about records once a channel message has reached its ``END`` frame and the
whole payload has been parsed with ``json.loads``.  This module closes that
gap:

* :class:`RecordScanner` is a byte-wise state machine over a concatenated
  stream of JSON values (``{"a":1}{"b":2}`` or whitespace/newline separated
  values, including a single document).  It publishes a value the moment its
  closing byte arrives.  String/escape state -- including a backslash or a
  ``\\uXXXX`` escape split across ``feed`` boundaries -- and container depth
  are carried between calls, so arbitrary byte cuts and frame boundaries are
  safe.  Only the bytes of the record currently in flight are retained.
* :class:`StreamingRecordHub` decodes the v1 wire frames (``protocol``) and
  owns one scanner per channel.  Its CANCEL/OPEN bookkeeping mirrors
  :class:`adc012.channels.Channels`: CANCEL discards the channel's partial
  record state and closes the channel until OPEN; OPEN starts a new epoch with
  a fresh scanner.  A half-finished record can therefore never cross a
  cancellation boundary or merge with the reopened epoch's bytes.
* :func:`parse_records_payload` is the one-shot complete-payload reference:
  the same ``json.JSONDecoder.raw_decode`` loop over the whole payload that the
  streaming scanner must match record for record.

Each delivered :class:`StreamRecord` carries the stable identity
``(channel, epoch, message_index, record_index)`` plus the exact JSON span and
the wire-stream offset at which the record became complete.
"""

import json
from dataclasses import dataclass

from .protocol import CANCEL, END, HEADER_BYTES, OPEN, decode_one
from .recovery import Parser

_WHITESPACE = frozenset(b" \t\r\n")
_QUOTE = ord('"')
_BACKSLASH = ord("\\")
_OPEN_CURLY = ord("{")
_CLOSE_CURLY = ord("}")
_OPEN_SQUARE = ord("[")
_CLOSE_SQUARE = ord("]")

MODE_OUTSIDE = "outside"
MODE_CONTAINER = "container"
MODE_STRING = "string"
MODE_LITERAL = "literal"
MODE_NUMBER = "number"

# Number sub-states (JSON number grammar: [-]int [frac] [exp]).
NUM_LEAD = "num_lead"      # leading '-' consumed, a digit must follow
NUM_INT = "num_int"        # integer digits
NUM_FRAC = "num_frac"      # fractional digits
NUM_EXP = "num_exp"        # exponent: e/E, optional sign, then digits


@dataclass(frozen=True)
class JsonRecord:
    """A complete JSON value decoded from its exact source span."""

    raw: bytes
    value: object


@dataclass(frozen=True)
class StreamRecord:
    """A record delivered while its enclosing channel message may still flow."""

    channel: int
    epoch: int
    message_index: int
    record_index: int
    value: object
    raw: bytes
    #: Position in the encoded frame stream at the end of the frame that
    #: carried the record's final byte.
    offset: int

    @property
    def identity(self) -> tuple[int, int, int, int]:
        return self.channel, self.epoch, self.message_index, self.record_index


@dataclass(frozen=True)
class MessageEnd:
    channel: int
    epoch: int
    message_index: int
    offset: int


class RecordScanner:
    """Incremental boundary scanner + decoder for a stream of JSON values.

    Feed arbitrary byte chunks (frame payloads or raw JSON cuts).  Each call
    returns the records completed by those bytes.  The scanner never raises on
    a prefix that is merely incomplete; malformed completed spans raise from
    ``json.loads`` exactly as a one-shot parse would.
    """

    def __init__(self, max_record: int = 1 << 20):
        if max_record < 1:
            raise ValueError("max_record must be positive")
        self.max_record = max_record
        self._value = bytearray()
        self._mode = MODE_OUTSIDE
        self._depth = 0
        self._in_string = False
        self._escaped = False
        self._literal_left = 0
        self._num_phase = NUM_INT
        self._num_exp_sign = False

    # -- public API -------------------------------------------------------
    def feed(self, data: bytes) -> list[JsonRecord]:
        produced: list[JsonRecord] = []
        for byte in data:
            record, pushback = self._step(byte)
            if record is not None:
                produced.append(record)
            while pushback is not None:
                record, pushback = self._step(pushback)
                if record is not None:
                    produced.append(record)
        return produced

    def reset(self) -> None:
        """Discard every byte and parser state of the record in flight."""
        self._value.clear()
        self._mode = MODE_OUTSIDE
        self._depth = 0
        self._in_string = False
        self._escaped = False
        self._literal_left = 0
        self._num_phase = NUM_INT
        self._num_exp_sign = False

    def flush(self) -> list[JsonRecord]:
        """End of the enclosing message/byte stream.

        Objects, arrays, strings and fixed-length literals self-terminate.
        A top-level number has no closing marker: its extent is only known
        once a non-number byte arrives or the stream ends, so a number still
        open here is finalized as the last record.  Any other half-scanned
        value is an incomplete record and raises.
        """
        if self._mode == MODE_NUMBER:
            return [self._finish_value()]
        if self._mode != MODE_OUTSIDE:
            raise ValueError("incomplete JSON record at end of stream")
        return []

    @property
    def pending_bytes(self) -> int:
        """Bytes retained for the record that has not closed yet."""
        return len(self._value)

    @property
    def at_boundary(self) -> bool:
        """True when no value is half-scanned (safe at a message END)."""
        return self._mode == MODE_OUTSIDE and not self._value

    # -- state machine ----------------------------------------------------
    def _append(self, byte: int) -> None:
        self._value.append(byte)
        if len(self._value) > self.max_record:
            raise ValueError("streaming record exceeds max_record")

    def _finish_value(self) -> JsonRecord:
        raw = bytes(self._value)
        # Decode the complete span only: a split UTF-8 sequence can never be
        # inside a finished value because the closing ASCII punctuation has
        # already arrived with all content bytes.
        value = json.loads(raw.decode("utf-8"))
        self.reset()
        return JsonRecord(raw=raw, value=value)

    def _begin_value(self, byte: int) -> None:
        self._append(byte)
        if byte == _OPEN_CURLY or byte == _OPEN_SQUARE:
            self._mode = MODE_CONTAINER
            self._depth = 1
        elif byte == _QUOTE:
            self._mode = MODE_STRING
            self._in_string = True
        elif byte == ord("t"):
            self._mode = MODE_LITERAL
            self._literal_left = 3  # "rue"
        elif byte == ord("f"):
            self._mode = MODE_LITERAL
            self._literal_left = 4  # "alse"
        elif byte == ord("n"):
            self._mode = MODE_LITERAL
            self._literal_left = 3  # "ull"
        elif byte == ord("-") or 0x30 <= byte <= 0x39:
            self._mode = MODE_NUMBER
            self._num_phase = NUM_LEAD if byte == ord("-") else NUM_INT
            self._num_exp_sign = False
        else:
            raise ValueError(f"invalid JSON record start byte: 0x{byte:02x}")

    def _step(self, byte: int) -> tuple[JsonRecord | None, int | None]:
        if self._mode == MODE_OUTSIDE:
            if byte in _WHITESPACE:
                return None, None
            self._begin_value(byte)
            return None, None

        if self._mode == MODE_NUMBER:
            if 0x30 <= byte <= 0x39:
                self._append(byte)
                if self._num_phase == NUM_LEAD:
                    self._num_phase = NUM_INT
                return None, None
            if byte == ord(".") and self._num_phase == NUM_INT:
                self._append(byte)
                self._num_phase = NUM_FRAC
                return None, None
            if byte in (ord("e"), ord("E")) and self._num_phase in (NUM_INT, NUM_FRAC):
                self._append(byte)
                self._num_phase = NUM_EXP
                self._num_exp_sign = False
                return None, None
            if (byte in (ord("+"), ord("-")) and self._num_phase == NUM_EXP
                    and not self._num_exp_sign):
                self._append(byte)
                self._num_exp_sign = True
                return None, None
            # Not a legal continuation of this number (e.g. the '-' starting
            # the next concatenated number in ``6.0186-627667``).  Close the
            # number and reprocess the terminator as the next value's start.
            record = self._finish_value()
            return record, byte

        if self._mode == MODE_LITERAL:
            self._append(byte)
            self._literal_left -= 1
            if self._literal_left == 0:
                return self._finish_value(), None
            return None, None

        return self._step_structured(byte)

    def _step_structured(self, byte: int) -> tuple[JsonRecord | None, int | None]:
        completed = False
        if self._in_string:
            if self._escaped:
                # The byte following a backslash is always content; this is
                # what keeps ``\"`` and a split ``\uXXXX`` from closing the
                # string or losing the escape across a feed boundary.
                self._escaped = False
            elif byte == _BACKSLASH:
                self._escaped = True
            elif byte == _QUOTE:
                self._in_string = False
                if self._mode == MODE_STRING:
                    completed = True
        else:
            if byte == _QUOTE:
                self._in_string = True
            elif byte == _OPEN_CURLY or byte == _OPEN_SQUARE:
                self._depth += 1
            elif byte == _CLOSE_CURLY or byte == _CLOSE_SQUARE:
                self._depth -= 1
                if self._depth < 0:
                    raise ValueError("unbalanced JSON closing bracket")
                if self._depth == 0:
                    completed = True

        self._append(byte)
        if completed:
            return self._finish_value(), None
        return None, None


@dataclass
class _ChannelState:
    epoch: int
    scanner: RecordScanner
    message_index: int = 0
    record_index: int = 0
    message_bytes: int = 0

    def reset_partial(self) -> None:
        self.scanner.reset()
        self.record_index = 0
        self.message_bytes = 0


class StreamingRecordHub:
    """Frame-stream feeder that publishes complete records per channel.

    Usage::

        hub = StreamingRecordHub()
        for chunk in wire_chunks:
            for record in hub.feed(chunk):
                sink.accept(record)
        hub.finish()
    """

    def __init__(self, max_message: int = 1 << 20):
        if max_message < 1:
            raise ValueError("max_message must be positive")
        self.max_message = max_message
        self._wire = bytearray()
        #: Logical offset in the encoded frame stream of decoded frames.
        self._wire_position = 0
        self._epochs: dict[int, int] = {}
        self._closed: set[int] = set()
        self._channels: dict[int, _ChannelState] = {}
        #: Every record delivered so far, in delivery order.
        self.records: list[StreamRecord] = []
        self.message_ends: list[MessageEnd] = []

    def feed(self, chunk: bytes) -> tuple[StreamRecord, ...]:
        self._wire.extend(chunk)
        emitted: list[StreamRecord] = []
        while True:
            frame = decode_one(self._wire)
            if frame is None:
                break
            frame_end = self._wire_position + HEADER_BYTES + len(frame.payload)
            self._wire_position = frame_end
            emitted.extend(self._accept(frame, frame_end))
        if emitted:
            self.records.extend(emitted)
        return tuple(emitted)

    def finish(self) -> "StreamingRecordHub":
        if self._wire:
            raise ValueError("truncated frame")
        return self

    # -- observability ----------------------------------------------------
    def pending_bytes(self) -> int:
        """Buffered wire tail plus all channels' in-flight record spans."""
        return len(self._wire) + sum(
            state.scanner.pending_bytes for state in self._channels.values()
        )

    def channel_pending_bytes(self, channel: int) -> int:
        state = self._channels.get(channel)
        return state.scanner.pending_bytes if state is not None else 0

    def channel_message_bytes(self, channel: int) -> int:
        state = self._channels.get(channel)
        return state.message_bytes if state is not None else 0

    def is_closed(self, channel: int) -> bool:
        return channel in self._closed

    # -- frame dispatch (same boundary rules as channels.Channels) --------
    def _channel_state(self, channel: int) -> _ChannelState:
        state = self._channels.get(channel)
        if state is None:
            state = _ChannelState(
                epoch=self._epochs.get(channel, 0),
                scanner=RecordScanner(self.max_message),
            )
            self._channels[channel] = state
        return state

    def _accept(self, frame, frame_end: int) -> tuple[StreamRecord, ...]:
        channel = frame.channel

        if frame.flags == CANCEL:
            # Cancellation boundary: drop the half-built record and all
            # reassembly state.  Already delivered records are untouched.
            self._closed.add(channel)
            state = self._channels.get(channel)
            if state is not None:
                state.reset_partial()
            return ()

        if frame.flags == OPEN:
            self._closed.discard(channel)
            epoch = self._epochs.get(channel, 0) + 1
            self._epochs[channel] = epoch
            # Fresh scanner: bytes of the previous epoch's unfinished record
            # can never be joined with the reopened channel's bytes.
            self._channels[channel] = _ChannelState(
                epoch=epoch, scanner=RecordScanner(self.max_message)
            )
            return ()

        if channel in self._closed:
            raise ValueError(f"channel {channel} is cancelled")

        state = self._channel_state(channel)
        if state.message_bytes + len(frame.payload) > self.max_message:
            raise ValueError(f"channel {channel} message too large")
        state.message_bytes += len(frame.payload)

        parsed_records = list(state.scanner.feed(frame.payload))
        if frame.flags == END:
            # Message end terminates a trailing marker-less scalar number and
            # rejects any other half-finished value.
            parsed_records.extend(state.scanner.flush())

        emitted: list[StreamRecord] = []
        for parsed in parsed_records:
            record = StreamRecord(
                channel=channel,
                epoch=state.epoch,
                message_index=state.message_index,
                record_index=state.record_index,
                value=parsed.value,
                raw=parsed.raw,
                offset=frame_end,
            )
            state.record_index += 1
            emitted.append(record)

        if frame.flags == END:
            if not state.scanner.at_boundary:
                raise ValueError(
                    f"channel {channel} message {state.message_index} ends with "
                    "an incomplete JSON record"
                )
            self.message_ends.append(
                MessageEnd(channel, state.epoch, state.message_index, frame_end)
            )
            state.message_index += 1
            state.record_index = 0
            state.message_bytes = 0

        return tuple(emitted)


class StreamingRecordSink:
    """Collects delivered :class:`StreamRecord` objects like ``RecordSink``."""

    def __init__(self):
        self.records: list[StreamRecord] = []

    def accept(self, record: StreamRecord) -> None:
        self.records.append(record)

    def values(self) -> list[object]:
        return [record.value for record in self.records]


def parse_records_payload(payload: bytes) -> list[object]:
    """One-shot reference: all JSON values in a complete message payload."""
    text = payload.decode("utf-8")
    decoder = json.JSONDecoder()
    records: list[object] = []
    index = 0
    length = len(text)
    while True:
        while index < length and text[index] in " \t\r\n":
            index += 1
        if index >= length:
            break
        value, end = decoder.raw_decode(text, index)
        records.append(value)
        index = end
    return records


def reference_records(data: bytes, chunk_size: int | None = None) -> list[StreamRecord]:
    """Full-payload reference over an encoded frame stream.

    Reassembles every message with the existing ``Parser`` (waiting for all
    END frames) and only then parses each complete payload.  Returned records
    carry ``offset=len(data)`` because they are only knowable once the whole
    stream has been staged.
    """
    parser = Parser()
    messages = []
    if chunk_size is None:
        messages.extend(parser.feed(data))
    else:
        for start in range(0, len(data), chunk_size):
            messages.extend(parser.feed(data[start:start + chunk_size]))
    parser.finish()

    result: list[StreamRecord] = []
    message_counts: dict[tuple[int, int], int] = {}
    for message in messages:
        key = (message.channel, message.epoch)
        message_index = message_counts.get(key, 0)
        for record_index, value in enumerate(parse_records_payload(message.payload)):
            result.append(StreamRecord(
                channel=message.channel,
                epoch=message.epoch,
                message_index=message_index,
                record_index=record_index,
                value=value,
                raw=b"",
                offset=len(data),
            ))
        message_counts[key] = message_index + 1
    return result


def identity_values(records: list[StreamRecord]) -> list[tuple]:
    """Comparison projection: stable identity plus decoded value."""
    return [
        (record.channel, record.epoch, record.message_index,
         record.record_index, record.value)
        for record in records
    ]


def run_streaming(data: bytes, chunk_size: int = 31,
                  sink: StreamingRecordSink | None = None
                  ) -> tuple[StreamingRecordHub, StreamingRecordSink]:
    """Feed a complete encoded stream in fixed-size wire chunks."""
    hub = StreamingRecordHub()
    sink = sink or StreamingRecordSink()
    for start in range(0, len(data), chunk_size):
        for record in hub.feed(data[start:start + chunk_size]):
            sink.accept(record)
    hub.finish()
    return hub, sink
