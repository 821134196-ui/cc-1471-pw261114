"""Link-selection policies.

Three policies share the same queue, estimators and receiver so that the only
differing variable is *how the sender uses its two connections*.

AdaptivePolicy (the proposed dual-connection sender)
    Pointwise traffic rides the fast link while it is healthy, is held during
    short stalls, and spills to the slow link when the fast link is down or
    stalled longer than the point's remaining freshness. Control/seq traffic
    is routed by estimated completion time and fails over on RTO. Superseded
    or expired point messages are never retransmitted.

FixedPrimaryBackupPolicy (baseline 1)
    Everything goes over the fast (primary) link. The slow (backup) link is
    only touched while the primary explicitly reports DOWN; silent blackholes
    and stalls are not visible to this policy, so it keeps timing out on the
    primary.

RemainingTimePolicy (baseline 2)
    Every message is routed to whichever link has the smallest estimated
    time-to-ack, using the same estimators as the adaptive policy. It reacts to
    stalls, but is value-blind: no supersession/freshness handling, so stale
    point readings consume the same retransmission budget as control messages.
"""

from __future__ import annotations

from abc import ABC, abstractmethod

from .estimator import LinkState
from .links import Link
from .model import Kind, Message
from .queue import TransportQueue


class Policy(ABC):
    name: str = "policy"

    def __init__(self, fast: Link, slow: Link) -> None:
        self.fast = fast
        self.slow = slow
        self.links = {fast.name: fast, slow.name: slow}

    @abstractmethod
    def choose(self, msg: Message, queue: TransportQueue, now: float) -> Link | None:
        """Pick a link for a new transmission, or None to hold the message."""

    def on_rto(self, msg: Message, queue: TransportQueue, now: float) -> str | None:
        """Pick a link for an RTO retransmission; default: keep the same link."""
        return msg.last_link

    # ------------------------------------------------------------- shared bits
    def _usable(self, link: Link, now: float) -> bool:
        return link.estimator.available(now)

    def _faster_eta(self, msg: Message, now: float) -> Link:
        ef = self.fast.estimator.estimated_send_time(msg, now)
        es = self.slow.estimator.estimated_send_time(msg, now)
        return self.fast if ef <= es else self.slow


class AdaptivePolicy(Policy):
    name = "adaptive-dual"

    def choose(self, msg: Message, queue: TransportQueue, now: float) -> Link | None:
        fast_state = self.fast.estimator.refresh_state(now)
        slow_state = self.slow.estimator.refresh_state(now)

        if msg.kind is Kind.POINT:
            # Value-aware routing: a point reading is only useful if it can
            # land before it goes stale.
            ttl_left: float | None = None
            if msg.ttl is not None:
                ttl_left = msg.captured_at + msg.ttl - now

            if fast_state is LinkState.UP:
                return self.fast
            if fast_state is LinkState.STALLED:
                eta_slow = self.slow.estimator.estimated_send_time(msg, now)
                # Don't burn slow-link capacity if the fast link will likely
                # return before the reading expires.
                if slow_state is not LinkState.DOWN and (
                    ttl_left is None or eta_slow < ttl_left
                ):
                    return self.slow
                return None
            # fast DOWN
            if self._usable(self.slow, now):
                eta_slow = self.slow.estimator.estimated_send_time(msg, now)
                if ttl_left is None or eta_slow < ttl_left:
                    return self.slow
            return None

        # CONTROL and SEQ: must get through — pick the link with the smallest
        # estimated completion time among available links.
        candidates = [l for l in (self.fast, self.slow) if self._usable(l, now)]
        if not candidates:
            return None
        return min(candidates, key=lambda l: l.estimator.estimated_send_time(msg, now))

    def on_rto(self, msg: Message, queue: TransportQueue, now: float) -> str | None:
        # Expendable readings are not worth a retransmission once stale or
        # replaced; the queue sweeps them, but guard here as well.
        if msg.kind is Kind.POINT:
            if msg.superseded or not msg.fresh_at(now):
                return None

        current = self.links.get(msg.last_link) if msg.last_link else None
        other = self.slow if current is self.fast else self.fast

        if msg.kind is Kind.CONTROL:
            # Control messages fail over aggressively: any other usable link.
            if current is None or not self._usable(current, now):
                if self._usable(other, now):
                    return other.name
            # Also fail over when the current link is the worse ETA by a wide
            # margin (e.g. fast link stalled mid-flight).
            if self._usable(other, now):
                eta_cur = current.estimator.estimated_send_time(msg, now)
                eta_oth = other.estimator.estimated_send_time(msg, now)
                if eta_oth < 0.7 * eta_cur:
                    return other.name
            return current.name if current is not None else other.name

        # SEQ: fail over only when the current link is unusable.
        if current is None or not self._usable(current, now):
            if self._usable(other, now):
                return other.name
            return current.name if current is not None else other.name
        return current.name


class FixedPrimaryBackupPolicy(Policy):
    name = "fixed-primary-backup"

    def choose(self, msg: Message, queue: TransportQueue, now: float) -> Link | None:
        fast_state = self.fast.estimator.refresh_state(now)
        if fast_state is not LinkState.DOWN:
            # Stalls and blackholes are invisible: keep using the primary.
            return self.fast
        if self._usable(self.slow, now):
            return self.slow
        return None

    def on_rto(self, msg: Message, queue: TransportQueue, now: float) -> str | None:
        # Classic primary/backup: an RTO is normally just a retransmit on the
        # primary. Only after two consecutive timeouts (a strong indication of
        # a silent blackhole the link layer did not report) does it grudgingly
        # fail over — later and less selectively than the adaptive policy.
        if self.fast.estimator.refresh_state(now) is LinkState.DOWN:
            return self.slow.name if self._usable(self.slow, now) else self.fast.name
        if msg.consecutive_rto >= 2 and self._usable(self.slow, now):
            return self.slow.name
        return self.fast.name


class RemainingTimePolicy(Policy):
    name = "remaining-time"

    def choose(self, msg: Message, queue: TransportQueue, now: float) -> Link | None:
        candidates = [l for l in (self.fast, self.slow) if self._usable(l, now)]
        if not candidates:
            return None
        # Min estimated time-to-ack for every message, regardless of value.
        return min(candidates, key=lambda l: l.estimator.estimated_send_time(msg, now))

    def on_rto(self, msg: Message, queue: TransportQueue, now: float) -> str | None:
        # Value-blind: retransmit everything (including stale/superseded
        # points), routed by the smallest estimated time-to-ack.
        candidates = [l for l in (self.fast, self.slow) if self._usable(l, now)]
        if not candidates:
            return msg.last_link
        return min(
            candidates, key=lambda l: l.estimator.estimated_send_time(msg, now)
        ).name
