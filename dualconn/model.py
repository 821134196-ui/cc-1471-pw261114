"""Message model: the three kinds of traffic produced by one acquisition run.

Message kinds
-------------
CONTROL
    Cannot be skipped or merged. Globally ordered on the control stream, never
    expires, always retransmitted until acknowledged (e.g. arm/disarm commands,
    configuration changes, end-of-batch markers).

SEQ
    Sequential readings with a causal dependency: reading n is only meaningful
    if reading n-1 was delivered. Ordered within its stream, never expires;
    retransmitted like control traffic but at lower scheduling priority.

POINT
    Pointwise, latest-value-wins readings (e.g. a fast temperature or vibration
    channel). Messages on the same point stream supersede each other: once a
    newer value exists, an undelivered older one is no longer worth re-sending.
    Each carries a freshness TTL measured from its capture time.
"""

from __future__ import annotations

import itertools
from dataclasses import dataclass, field
from enum import Enum

_seq_counter = itertools.count(1)


class Kind(Enum):
    CONTROL = "control"
    SEQ = "seq"
    POINT = "point"


# Control is the highest-priority class; point traffic is expendable.
KIND_PRIORITY = {Kind.CONTROL: 0, Kind.SEQ: 1, Kind.POINT: 2}


@dataclass
class Message:
    kind: Kind
    stream: str
    stream_seq: int          # per-stream monotonic sequence number
    size: int                # wire payload size in bytes
    captured_at: float       # simulated capture time
    ttl: float | None = None # freshness deadline offset, POINT only
    msg_id: int = field(default_factory=lambda: next(_seq_counter))

    # bookkeeping (not part of the payload semantics)
    sent_at: float | None = None
    acked_at: float | None = None
    deadline_at: float | None = None
    rto_deadline: float | None = None
    attempts: int = 0
    consecutive_rto: int = 0
    last_link: str | None = None
    superseded: bool = False
    expired: bool = False
    delivered: bool = False
    # simulator bookkeeping: a packet for the current attempt is already queued
    # on the wire; reset on every retransmission
    scheduled: bool = False
    # message ids that replaced this one while it was queued/in flight
    superseded_by: int | None = None

    def fresh_at(self, now: float) -> bool:
        """POINT messages go stale once their TTL elapses; other kinds don't."""
        if self.kind is not Kind.POINT or self.ttl is None:
            return True
        return now < self.captured_at + self.ttl

    def __repr__(self) -> str:  # pragma: no cover - debugging aid
        return (
            f"Message(id={self.msg_id}, {self.kind.value}, {self.stream}"
            f"#{self.stream_seq}, attempts={self.attempts})"
        )
