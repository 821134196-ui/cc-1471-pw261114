"""Per-link estimator.

Maintains, independently for each physical link:

* SRTT/RTTVAR (RFC 6298 style) and an RTO used both for retransmission timers
  and for deciding when a fast link has effectively stalled;
* a sliding-window delivery-rate estimate (bytes/s) based on completed
  data+ack round trips;
* a coarse link state: UP / STALLED / DOWN, which the scheduler uses to
  steer traffic away from the fast link during its intermittent pauses.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum

from .model import Message


class LinkState(Enum):
    UP = "up"
    STALLED = "stalled"   # no completed RTT for longer than the stall window
    DOWN = "down"         # explicit outage notification / blackhole


@dataclass
class LinkEstimator:
    name: str
    nominal_rtt: float
    nominal_rate_bps: float
    rate_window: float = 1.0
    stall_window: float = 0.6

    srtt: float = 0.0
    rttvar: float = 0.0
    rto: float = 1.0
    state: LinkState = LinkState.UP
    down_until: float = 0.0

    # completed (completion_time, bytes) samples for the sliding rate window
    _rate_samples: list[tuple[float, int]] = field(default_factory=list)
    _last_rtt_at: float = 0.0
    _min_rtt: float = float("inf")
    rtt_observations: int = 0
    rto_events: int = 0

    def __post_init__(self) -> None:
        self.srtt = self.nominal_rtt
        self.rttvar = self.nominal_rtt / 2
        self.rto = self._clamp_rto(self.srtt + max(self.rttvar, 0.1))

    @staticmethod
    def _clamp_rto(value: float) -> float:
        # Cap at 3 s: longer blackholes/outages are detected via link state,
        # while this bounds recovery latency when a packet is silently lost.
        return min(3.0, max(0.1, value))

    # ------------------------------------------------------------------- state
    def mark_down(self, now: float, until: float) -> None:
        self.down_until = until
        self.state = LinkState.DOWN

    def refresh_state(self, now: float) -> LinkState:
        """Re-evaluate UP/STALLED/DOWN from the most recent observations."""
        if now < self.down_until:
            self.state = LinkState.DOWN
            return self.state
        if self.state is LinkState.DOWN:
            # outage ended; reset so the link restarts with nominal estimates
            self.state = LinkState.UP
            self._rate_samples.clear()
        if self._last_rtt_at == 0.0:
            return self.state
        if now - self._last_rtt_at > self.stall_window:
            self.state = LinkState.STALLED
        else:
            self.state = LinkState.UP
        return self.state

    def available(self, now: float) -> bool:
        return self.refresh_state(now) is not LinkState.DOWN

    # --------------------------------------------------------------- RTT / RTO
    def on_rtt(self, rtt: float, now: float, bytes_delivered: int) -> None:
        self.rtt_observations += 1
        self._min_rtt = min(self._min_rtt, rtt)
        if self.rtt_observations == 1:
            self.srtt = rtt
            self.rttvar = rtt / 2
        else:
            alpha, beta = 0.125, 0.25
            self.rttvar = (1 - beta) * self.rttvar + beta * abs(self.srtt - rtt)
            self.srtt = (1 - alpha) * self.srtt + alpha * rtt
        self.rto = self._clamp_rto(self.srtt + max(4 * self.rttvar, 0.1))
        self._last_rtt_at = now
        self._rate_samples.append((now, bytes_delivered))
        self._prune(now)
        self.refresh_state(now)

    def note_rto(self, now: float) -> None:
        self.rto_events += 1
        # Back off without any new RTT information.
        self.rto = self._clamp_rto(self.rto * 2.0)
        self.refresh_state(now)

    # ------------------------------------------------------------------- rates
    def _prune(self, now: float) -> None:
        cutoff = now - self.rate_window
        self._rate_samples = [s for s in self._rate_samples if s[0] >= cutoff]

    def delivery_rate_bps(self, now: float) -> float:
        """Bytes/s of successfully completed transfers over the window."""
        self._prune(now)
        if not self._rate_samples:
            # Cold start: trust the nominal capacity until samples arrive.
            return self.nominal_rate_bps
        span = max(now - self._rate_samples[0][0], 0.05)
        return sum(b for _, b in self._rate_samples) / span

    def estimated_send_time(self, msg: Message, now: float) -> float:
        """Estimated time until this message's ack comes back if sent now."""
        rate = self.delivery_rate_bps(now)
        tx = msg.size / max(rate, 1.0)
        # Stalled links only pay the (pessimistic) RTO: no fresh RTT exists.
        rtt = self.rto if self.refresh_state(now) is LinkState.STALLED else self.srtt
        return tx + rtt

    def snapshot(self) -> dict[str, float | str]:
        return {
            "link": self.name,
            "state": self.state.value,
            "srtt_ms": round(self.srtt * 1000, 1),
            "rto_ms": round(self.rto * 1000, 1),
            "rtt_samples": self.rtt_observations,
            "rto_events": self.rto_events,
        }
