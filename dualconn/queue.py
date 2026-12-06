"""Value-aware transport queue.

The queue is the component that knows *which readings are still worth sending*.

* Three priority FIFO lanes: CONTROL > SEQ > POINT.
* POINT messages supersede earlier undelivered messages on the same stream.
  A superseded queued message is removed before it ever consumes bandwidth; a
  superseded in-flight message is allowed to finish but is never retransmitted.
* POINT messages carry a freshness TTL. Once stale they are evicted from both
  the ready queue and the in-flight table, so the sender stops spending
  bandwidth on data the receiver no longer wants.
* CONTROL and SEQ messages are never superseded and never expire: control
  messages survive every queue sweep and every link outage.
"""

from __future__ import annotations

from collections import deque

from .model import KIND_PRIORITY, Kind, Message


class TransportQueue:
    def __init__(self) -> None:
        self._lanes: dict[Kind, deque[Message]] = {
            Kind.CONTROL: deque(),
            Kind.SEQ: deque(),
            Kind.POINT: deque(),
        }
        self.in_flight: dict[int, Message] = {}
        # stream -> newest point message id currently queued or in flight
        self._latest_point: dict[str, int] = {}

        self.peak_size = 0
        self.dropped_superseded = 0
        self.dropped_expired = 0

    # ------------------------------------------------------------------ input
    def enqueue(self, msg: Message) -> list[Message]:
        """Add a freshly captured message.

        Returns the list of earlier messages that this one superseded
        (always empty for non-POINT traffic).
        """
        evicted: list[Message] = []
        if msg.kind is Kind.POINT:
            old_id = self._latest_point.get(msg.stream)
            if old_id is not None and old_id != msg.msg_id:
                old = self._find(old_id)
                if old is not None and not old.delivered:
                    old.superseded = True
                    old.superseded_by = msg.msg_id
                    evicted.append(old)
                    if old_id in self.in_flight:
                        # Let the current transmission finish; RTO/ACK logic
                        # checks the flag and will not retransmit it.
                        pass
                    else:
                        self.dropped_superseded += 1
            self._latest_point[msg.stream] = msg.msg_id

        self._lanes[msg.kind].append(msg)
        self.peak_size = max(self.peak_size, self.size)
        return evicted

    # ------------------------------------------------------------ bookkeeping
    def _find(self, msg_id: int) -> Message | None:
        if msg_id in self.in_flight:
            return self.in_flight[msg_id]
        for lane in self._lanes.values():
            for m in lane:
                if m.msg_id == msg_id:
                    return m
        return None

    @property
    def size(self) -> int:
        return sum(len(lane) for lane in self._lanes.values()) + len(self.in_flight)

    def queued_by_kind(self, kind: Kind) -> int:
        return len(self._lanes[kind])

    # -------------------------------------------------------------------- send
    def pop_ready(self, now: float) -> Message | None:
        """Return the highest-priority message still worth transmitting.

        Invalidated entries (superseded via :meth:`enqueue` or stale via TTL)
        are skipped here; their drop counters were already charged at the
        moment they became invalid (enqueue / drop_current_head / sweep).
        """
        self.sweep_expired(now)
        for kind in sorted(Kind, key=lambda k: KIND_PRIORITY[k]):
            lane = self._lanes[kind]
            while lane:
                msg = lane.popleft()
                if msg.superseded or not msg.fresh_at(now):
                    if not msg.superseded:
                        msg.expired = True
                        self.dropped_expired += 1
                    continue
                self.in_flight[msg.msg_id] = msg
                return msg
        return None

    def peek_oldest_queued(self, kind: Kind | None = None) -> Message | None:
        """Oldest still-valid queued message, without removing it."""
        kinds = [kind] if kind is not None else sorted(Kind, key=lambda k: KIND_PRIORITY[k])
        for k in kinds:
            for msg in self._lanes[k]:
                if not msg.superseded and msg.fresh_at(msg.captured_at):
                    return msg
        return None

    def drop_current_head(self, msg: Message) -> None:
        """Remove a queued message discovered stale during scheduling."""
        try:
            self._lanes[msg.kind].remove(msg)
        except ValueError:
            return
        if msg.superseded:
            self.dropped_superseded += 1
        else:
            self.dropped_expired += 1
            msg.expired = True

    def requeue(self, msg: Message) -> None:
        """Put a timed-out message back at the head of its lane."""
        self.in_flight.pop(msg.msg_id, None)
        msg.scheduled = False
        if msg.superseded:
            # Enqueue marked it superseded while it was in flight; the RTO
            # path now confirms it will never be retransmitted.
            self.dropped_superseded += 1
            return
        if msg.expired:
            return
        self._lanes[msg.kind].appendleft(msg)

    # --------------------------------------------------------------- acks / TTL
    def ack(self, msg_id: int) -> Message | None:
        msg = self.in_flight.pop(msg_id, None)
        if msg is not None:
            msg.delivered = True
        return msg

    def rto_due(self, now: float) -> list[Message]:
        return [
            m for m in self.in_flight.values()
            if m.rto_deadline is not None and now >= m.rto_deadline
        ]

    def sweep_expired(self, now: float) -> list[Message]:
        """Remove stale POINT messages from lanes and the in-flight table."""
        stale: list[Message] = []
        for msg in list(self.in_flight.values()):
            if msg.kind is Kind.POINT and not msg.fresh_at(now):
                msg.expired = True
                stale.append(msg)
                del self.in_flight[msg.msg_id]
                self.dropped_expired += 1
        return stale

    def all_pending(self) -> list[Message]:
        return list(self.in_flight.values()) + [
            m for lane in self._lanes.values() for m in lane
        ]
