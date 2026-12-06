"""Simulated links: controlled delay, reordering, stalls and outages.

A :class:`Link` is a deterministic (seeded) channel with:

* a fixed nominal capacity (bytes/s) — the fast link is high throughput but
  pauses intermittently, the slow link is low throughput but always available;
* a base one-way delay plus bounded jitter;
* a reordering control: with a configured probability the delivery is
  additionally delayed, so packets can overtake each other;
* scheduled *outages*: every packet whose full flight overlaps the outage
  window is black-holed (no ack), and the link reports itself DOWN;
* scheduled *blackholes*: short windows where packets vanish while the link
  otherwise looks alive — the sender must detect them via RTO.

The link does not implement congestion control; the sender's per-link
in-flight window limits outstanding data.
"""

from __future__ import annotations

import random
from dataclasses import dataclass, field

from .estimator import LinkEstimator


@dataclass
class LinkSpec:
    name: str
    rate_bps: float
    base_delay: float
    jitter: float = 0.0
    reorder_prob: float = 0.0
    reorder_extra_delay: float = 0.0
    # (start, end) windows; fully overlapping flights are dropped
    outages: list[tuple[float, float]] = field(default_factory=list)
    blackholes: list[tuple[float, float]] = field(default_factory=list)
    seed: int = 0


@dataclass
class Packet:
    msg_id: int
    size: int
    link: str
    send_time: float
    arrival: float


def _overlaps(flight_start: float, flight_end: float,
              windows: list[tuple[float, float]]) -> bool:
    return any(flight_start < end and flight_end > start
               for start, end in windows)


class Link:
    def __init__(self, spec: LinkSpec, stall_window: float) -> None:
        self.spec = spec
        self.rng = random.Random(spec.seed)
        self.estimator = LinkEstimator(
            name=spec.name,
            nominal_rtt=2 * spec.base_delay,
            nominal_rate_bps=spec.rate_bps,
            stall_window=stall_window,
        )
        self.sent_packets = 0
        self.lost_packets = 0
        self.delivered_bytes = 0

    @property
    def name(self) -> str:
        return self.spec.name

    # --------------------------------------------------------------- schedule
    def transmit(self, size: int, send_time: float
                 ) -> tuple[float | None, float]:
        """Schedule a data packet.

        Returns ``(arrival, service_time)``; ``arrival`` is ``None`` when the
        packet is black-holed or the link is in an outage. ``service_time`` is
        the serialization delay regardless of loss, useful for accounting.
        """
        self.sent_packets += 1
        service = size / self.spec.rate_bps
        delay = self.spec.base_delay + self.rng.uniform(0, self.spec.jitter)
        if self.rng.random() < self.spec.reorder_prob:
            delay += self.spec.reorder_extra_delay
        arrival = send_time + service + delay
        if _overlaps(send_time, arrival, self.spec.outages):
            self.lost_packets += 1
            # Tell the estimator immediately: this models link-layer failure
            # detection (carrier loss / connect error).
            active = [(s, e) for s, e in self.spec.outages
                      if send_time < e and arrival > s]
            end = max(e for _, e in active)
            self.estimator.mark_down(send_time, end)
            return None, service
        if _overlaps(send_time, arrival, self.spec.blackholes):
            self.lost_packets += 1
            # Silent loss: no explicit DOWN, RTO must discover it.
            return None, service
        return arrival, service

    def ack_delay(self, rng: random.Random) -> float:
        """One-way delay of an ack packet (acks are tiny: no serialization)."""
        return self.spec.base_delay + rng.uniform(0, self.spec.jitter)

    def is_down(self, now: float) -> bool:
        return now < self.estimator.down_until

    def outage_ends(self, now: float) -> float | None:
        active = [end for start, end in self.spec.outages if start <= now < end]
        return max(active) if active else None
