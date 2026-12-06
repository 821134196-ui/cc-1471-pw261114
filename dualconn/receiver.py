"""Receiver-side reorder buffer with per-stream semantics.

For every stream the receiver keeps the expected next sequence number and a
buffer of out-of-order arrivals.

* CONTROL and SEQ streams are *ordered*: data is only released when the next
  expected sequence number arrives; gaps are filled by the sender's
  retransmissions (driven by SACK feedback and RTO).
* POINT streams are *latest-value* streams: every arrival is accepted, even
  out of order, but out-of-order arrivals are flagged ``stale_on_arrival`` for
  metrics. Reordering still works here — the receiver never rejects a packet —
  it simply does not block delivery on gaps.

Every data packet gets an ack carrying the stream's cumulative ack plus a
selective-ack (SACK) list of buffered sequence numbers, so the sender can
retransmit only genuine gaps and suppress retransmissions of data that
already arrived on the other link.
"""

from __future__ import annotations

from dataclasses import dataclass, field

from .model import Kind, Message


@dataclass
class Ack:
    msg_id: int
    stream: str
    cumulative: int                 # next sequence number expected
    sacks: tuple[int, ...]          # buffered / received beyond cumulative
    now: float


@dataclass
class DeliveryRecord:
    message: Message
    delivered_at: float
    stale_on_arrival: bool          # newer point value already delivered
    reorder_depth: int              # packets already buffered ahead of it


@dataclass
class _StreamState:
    kind: Kind
    next_seq: int = 0
    buffer: dict[int, Message] = field(default_factory=dict)
    delivered_seqs: set[int] = field(default_factory=set)
    max_delivered_seq: int = -1


class Receiver:
    def __init__(self) -> None:
        self._streams: dict[str, _StreamState] = {}
        self.delivered: list[DeliveryRecord] = []
        self.duplicate_packets = 0
        self.reordered_packets = 0

    def _state(self, msg: Message) -> _StreamState:
        st = self._streams.get(msg.stream)
        if st is None:
            st = _StreamState(kind=msg.kind)
            self._streams[msg.stream] = st
        return st

    # ----------------------------------------------------------------- receive
    def receive(self, msg: Message, now: float) -> Ack:
        st = self._state(msg)

        if msg.stream_seq in st.delivered_seqs or msg.stream_seq in st.buffer:
            # Duplicate (retransmission after the original was merely delayed,
            # or the same message re-sent over both links).
            self.duplicate_packets += 1
            return self._ack(msg, st, now)

        if msg.stream_seq != st.next_seq:
            self.reordered_packets += 1

        depth = len(st.buffer)
        stale = False

        if st.kind is Kind.POINT:
            # Latest-value stream: accept immediately, flag if older than the
            # newest value already handed to the application.
            stale = msg.stream_seq < st.max_delivered_seq
            st.delivered_seqs.add(msg.stream_seq)
            st.max_delivered_seq = max(st.max_delivered_seq, msg.stream_seq)
            if msg.stream_seq == st.next_seq:
                st.next_seq += 1
            else:
                st.buffer[msg.stream_seq] = msg
            self.delivered.append(DeliveryRecord(msg, now, stale, depth))
        else:
            # Ordered stream: park out-of-order arrivals until the gap closes.
            st.buffer[msg.stream_seq] = msg
            self._drain(st, now)

        return self._ack(msg, st, now)

    def _drain(self, st: _StreamState, now: float) -> None:
        while st.next_seq in st.buffer:
            msg = st.buffer.pop(st.next_seq)
            st.delivered_seqs.add(st.next_seq)
            st.max_delivered_seq = max(st.max_delivered_seq, st.next_seq)
            st.next_seq += 1
            self.delivered.append(
                DeliveryRecord(msg, now, stale_on_arrival=False,
                               reorder_depth=len(st.buffer))
            )

    def _ack(self, msg: Message, st: _StreamState, now: float) -> Ack:
        return Ack(
            msg_id=msg.msg_id,
            stream=msg.stream,
            cumulative=st.next_seq,
            sacks=tuple(sorted(st.buffer.keys())),
            now=now,
        )

    # ------------------------------------------------------------------- query
    def delivered_ids(self) -> set[int]:
        return {rec.message.msg_id for rec in self.delivered}

    def stream_next_seq(self, stream: str) -> int:
        st = self._streams.get(stream)
        return st.next_seq if st is not None else 0
