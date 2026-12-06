"""The dual-connection sender: queue, estimators and reorder-aware receiver
glued together by a pluggable link-selection policy.

Duty cycle (driven by the simulator's tick events):

1. Handle RTO timers, highest-priority message first. SACK feedback suppresses
   retransmissions of data already delivered on the other link. Control/seq
   messages are retransmitted indefinitely (possibly via the other link);
   point messages are retransmitted only when still fresh and not superseded.
2. Sweep any other in-flight point messages whose freshness TTL elapsed.
3. While a link has window space, pop the highest-priority queued message the
   policy is willing to assign right now and transmit it.

Black-holed packets release their window charge immediately (the RTO timer
still owns retransmission timing), so queued control messages are never
blocked behind bytes known to be wasted.
"""

from __future__ import annotations

from dataclasses import dataclass, field

from .links import Link
from .model import KIND_PRIORITY, Kind, Message
from .policies import Policy
from .queue import TransportQueue
from .receiver import Ack, Receiver


@dataclass
class SenderCounters:
    transmissions: int = 0
    retransmissions: int = 0
    rto_timeouts: int = 0
    holds_no_link: int = 0
    point_skips_superseded: int = 0
    point_skips_expired: int = 0
    # link name -> bytes handed to that link
    bytes_per_link: dict[str, int] = field(default_factory=dict)


class DualConnSender:
    def __init__(
        self,
        fast: Link,
        slow: Link,
        policy: Policy,
        receiver: Receiver,
        *,
        window_bytes: int = 4096,
        max_point_attempts: int = 12,
    ) -> None:
        self.fast = fast
        self.slow = slow
        self.links = {fast.name: fast, slow.name: slow}
        self.policy = policy
        self.receiver = receiver
        self.queue = TransportQueue()
        self.window_bytes = window_bytes
        # Only expendable POINT traffic gives up; CONTROL/SEQ retry forever.
        self.max_point_attempts = max_point_attempts
        self.counters = SenderCounters()
        # link name -> bytes currently in flight on that link
        self._outstanding: dict[str, int] = {fast.name: 0, slow.name: 0}
        self._known_acked: set[int] = set()
        # Per-stream sequence numbers known delivered via SACK/cumulative ack,
        # even when the ack for this exact packet was lost or took another link.
        self._acked_stream_seqs: dict[str, set[int]] = {}

    # ------------------------------------------------------------------- input
    def send(self, msg: Message) -> None:
        """Application entry point: hand a captured message to the sender."""
        self.queue.enqueue(msg)

    # -------------------------------------------------------------------- pump
    def pump(self, now: float) -> None:
        # RTO first: a timed-out point reading that has just gone stale is a
        # policy decision (skip vs. retransmit), counted via the RTO path.
        self._handle_rto(now)
        # Then sweep anything else whose TTL elapsed without an RTO event.
        self.queue.sweep_expired(now)
        self._transmit_ready(now)

    # ------------------------------------------------------------- retransmit
    def _handle_rto(self, now: float) -> None:
        # Critical messages first: a timed-out control packet must not wait
        # behind a bulk of timed-out point readings.
        due = sorted(self.queue.rto_due(now),
                     key=lambda m: KIND_PRIORITY[m.kind])
        for msg in due:
            self.counters.rto_timeouts += 1
            msg.consecutive_rto += 1
            link = self.links[msg.last_link] if msg.last_link else self.fast
            link.estimator.note_rto(now)

            # SACK suppression: a prior ack (possibly returned over the other
            # link) already proved this stream sequence delivered. Retrying
            # would only produce a receiver-side duplicate.
            if msg.stream_seq in self._acked_stream_seqs.get(msg.stream, set()):
                self.queue.in_flight.pop(msg.msg_id, None)
                self._release_window(msg)
                msg.delivered = True
                self._known_acked.add(msg.msg_id)
                continue

            if msg.kind is Kind.POINT:
                # Value-aware policies (adaptive) give up on replaced or stale
                # readings; value-blind baselines keep retransmitting them.
                if (msg.superseded or not msg.fresh_at(now)) and \
                        self.policy.on_rto(msg, self.queue, now) is None:
                    self.queue.in_flight.pop(msg.msg_id, None)
                    self._release_window(msg)
                    if msg.superseded:
                        self.counters.point_skips_superseded += 1
                    else:
                        self.counters.point_skips_expired += 1
                        msg.expired = True
                    continue

            if msg.kind is Kind.POINT and msg.attempts >= self.max_point_attempts:
                # Safety valve for expendable readings only; CONTROL and SEQ
                # must be delivered and keep retrying until the slow link
                # (which never fails in these scenarios) carries them.
                self.queue.in_flight.pop(msg.msg_id, None)
                self._release_window(msg)
                msg.expired = True
                self.counters.point_skips_expired += 1
                continue

            target_name = self.policy.on_rto(msg, self.queue, now)
            if target_name is None:
                self.queue.in_flight.pop(msg.msg_id, None)
                self._release_window(msg)
                continue
            self.queue.requeue(msg)
            self.counters.retransmissions += 1

    # --------------------------------------------------------------- new sends
    def _transmit_ready(self, now: float) -> None:
        guard = 0
        while guard < 1024:
            guard += 1
            # Inspect the candidate without removing it, so a policy that
            # wants to hold it leaves the queue intact.
            candidate = self.queue.peek_oldest_queued()
            if candidate is None:
                return
            if candidate.superseded or not candidate.fresh_at(now):
                self.queue.drop_current_head(candidate)
                continue
            link = self.policy.choose(candidate, self.queue, now)
            if link is None:
                self.counters.holds_no_link += 1
                return
            if self._outstanding[link.name] >= self.window_bytes:
                # Preferred link's window is full; the fixed baseline must not
                # silently spill to its backup here. Other policies may try
                # whichever link still has room.
                if self.policy.name == "fixed-primary-backup":
                    return
                other = self.slow if link is self.fast else self.fast
                if (self._outstanding[other.name] < self.window_bytes
                        and other.estimator.available(now)):
                    link = other
                else:
                    return

            # Remove from the lane into the in-flight table.
            lane = self.queue._lanes[candidate.kind]
            try:
                lane.remove(candidate)
            except ValueError:
                continue
            self.queue.in_flight[candidate.msg_id] = candidate
            self._transmit(candidate, link, now)

    def _transmit(self, msg: Message, link: Link, now: float) -> None:
        msg.attempts += 1
        msg.sent_at = now if msg.sent_at is None else msg.sent_at
        msg.last_link = link.name
        msg.rto_deadline = now + link.estimator.rto
        self._outstanding[link.name] += msg.size
        msg._window_charged = True
        self.counters.transmissions += 1
        self.counters.bytes_per_link[link.name] = (
            self.counters.bytes_per_link.get(link.name, 0) + msg.size
        )
        link.estimator.refresh_state(now)

    # ---------------------------------------------------------------------- ack
    def on_ack(self, ack: Ack, link: Link, ack_arrival: float) -> None:
        known = self._acked_stream_seqs.setdefault(ack.stream, set())
        # Cumulative ack: every sequence below it has been received in order.
        known.update(range(ack.cumulative))
        known.update(ack.sacks)

        msg = self.queue.ack(ack.msg_id)
        if msg is None:
            # Already acked via the other link, or evicted as stale.
            self._known_acked.add(ack.msg_id)
            return
        self._release_window(msg)
        msg.acked_at = ack_arrival
        msg.consecutive_rto = 0
        rtt = ack_arrival - (msg.sent_at if msg.sent_at is not None else ack_arrival)
        link.estimator.on_rtt(max(rtt, 1e-6), ack_arrival, msg.size)
        self._known_acked.add(msg.msg_id)

    def on_packet_blackholed(self, msg: Message, link: Link) -> None:
        """The simulated link reports this packet will never arrive.

        The RTO timer still owns retransmission timing, but the window charge
        is released immediately so queued control messages are not blocked
        behind bytes known to be wasted.
        """
        if getattr(msg, "_window_charged", True):
            self._release_window(msg)
            msg._window_charged = False

    def _release_window(self, msg: Message) -> None:
        if msg.last_link is not None and getattr(msg, "_window_charged", True):
            self._outstanding[msg.last_link] = max(
                0, self._outstanding[msg.last_link] - msg.size
            )
            msg._window_charged = False

    # ------------------------------------------------------------------ status
    def outstanding_bytes(self, link_name: str) -> int:
        return self._outstanding[link_name]

    def drained(self) -> bool:
        return self.queue.size == 0
