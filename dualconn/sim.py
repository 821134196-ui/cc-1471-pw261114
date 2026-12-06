"""Event-driven simulation harness.

A single min-heap of timestamped events drives everything: traffic generation,
sender pump ticks, packet arrivals, ack arrivals and end-of-run evaluation.
All randomness is seeded per link and per scenario, so runs are reproducible.
"""

from __future__ import annotations

import heapq
import itertools
from dataclasses import dataclass, field

from .links import Link, LinkSpec
from .model import KIND_PRIORITY, Kind, Message
from .policies import AdaptivePolicy, FixedPrimaryBackupPolicy, RemainingTimePolicy, Policy
from .receiver import Receiver
from .sender import DualConnSender


# ------------------------------------------------------------------ scenarios
@dataclass
class StreamSpec:
    kind: Kind
    stream: str
    period: float            # mean inter-capture time
    size: int
    ttl: float | None = None # POINT only
    jitter: float = 0.0      # uniform capture jitter in [-jitter, +jitter]


@dataclass
class Scenario:
    name: str
    description: str
    duration: float
    fast: LinkSpec
    slow: LinkSpec
    streams: list[StreamSpec]
    seed: int = 42
    stall_window: float = 0.6
    window_bytes: int = 8192


# -------------------------------------------------------------------- metrics
@dataclass
class Metrics:
    scenario: str
    policy: str
    duration: float
    generated: int = 0
    delivered: int = 0
    # per-kind delivery
    generated_by_kind: dict[str, int] = field(default_factory=dict)
    delivered_by_kind: dict[str, int] = field(default_factory=dict)
    # control-specific guarantees
    control_missing: int = 0
    control_max_latency: float = 0.0
    # quality
    point_stale_delivered: int = 0
    point_expired_or_superseded: int = 0
    seq_gap_at_end: int = 0
    # transport cost
    total_transmissions: int = 0
    retransmissions: int = 0
    rto_timeouts: int = 0
    duplicate_packets: int = 0
    reordered_packets: int = 0
    wasted_transmissions: int = 0   # packets sent for superseded/expired points
    bytes_on_fast: int = 0
    bytes_on_slow: int = 0
    goodput_bytes: int = 0
    # latency
    control_latencies: list[float] = field(default_factory=list)
    seq_latencies: list[float] = field(default_factory=list)
    point_latencies: list[float] = field(default_factory=list)
    # end state
    queue_remaining: int = 0
    peak_queue: int = 0
    link_snapshots: list[dict] = field(default_factory=list)

    def pct(self, part: int, whole: int) -> str:
        return f"{100.0 * part / whole:5.1f}%" if whole else "  n/a"

    def as_row(self) -> str:
        ctrl_total = self.generated_by_kind.get(Kind.CONTROL.value, 0)
        ctrl_got = self.delivered_by_kind.get(Kind.CONTROL.value, 0)
        point_total = self.generated_by_kind.get(Kind.POINT.value, 0)
        waste = self.pct(self.wasted_transmissions, self.total_transmissions)
        return (
            f"{self.policy:>22} | "
            f"ctrl {ctrl_got:>3}/{ctrl_total:<3} | "
            f"del {self.pct(self.delivered, self.generated):>6} | "
            f"stale-pt {self.point_stale_delivered:>3} | "
            f"rtx {self.retransmissions:>4} | "
            f"rto {self.rto_timeouts:>4} | "
            f"dup {self.duplicate_packets:>3} | "
            f"waste {waste:>6} | "
            f"slow-bytes {self.bytes_on_slow:>7}"
        )


# ----------------------------------------------------------------------- engine
class Simulator:
    POLICIES: dict[str, type[Policy]] = {
        AdaptivePolicy.name: AdaptivePolicy,
        FixedPrimaryBackupPolicy.name: FixedPrimaryBackupPolicy,
        RemainingTimePolicy.name: RemainingTimePolicy,
    }

    def __init__(self, scenario: Scenario) -> None:
        self.sc = scenario
        # After acquisition stops, keep the clock running so queued control/seq
        # messages and in-flight retransmissions can drain.
        self.drain_seconds = 6.0
        self._events: list[tuple[float, int, str, object]] = []
        self._tie = itertools.count()
        self.now = 0.0
        self.fast = Link(scenario.fast, scenario.stall_window)
        self.slow = Link(scenario.slow, scenario.stall_window)
        self.receiver = Receiver()
        self._messages: dict[int, Message] = {}
        self._next_stream_seq: dict[str, int] = {}
        self._gen_rng = __import__("random").Random(scenario.seed)

    def _at(self, t: float, kind: str, payload: object = None) -> None:
        heapq.heappush(self._events, (t, next(self._tie), kind, payload))

    def run(self, policy_name: str) -> Metrics:
        policy_cls = self.POLICIES[policy_name]
        policy = policy_cls(self.fast, self.slow)
        sender = DualConnSender(
            self.fast, self.slow, policy, self.receiver,
            window_bytes=self.sc.window_bytes,
        )

        # First captures and periodic ticks
        for spec in self.sc.streams:
            self._schedule_capture(spec)
        tick = 0.01
        while tick < self.sc.duration:
            self._at(tick, "pump", sender)
            tick += 0.01
        # Drain phase: keep pumping after acquisition ends so queued control
        # and seq messages (and any in-flight retransmissions) can complete.
        drain_until = self.sc.duration + self.drain_seconds
        while tick < drain_until:
            self._at(tick, "pump", sender)
            tick += 0.01
        self._at(drain_until, "finish", sender)

        metrics = Metrics(
            scenario=self.sc.name, policy=policy_name,
            duration=self.sc.duration,
        )

        while self._events:
            t, _, kind, payload = heapq.heappop(self._events)
            self.now = t
            if kind == "capture":
                spec, = payload  # type: ignore[misc]
                if t >= self.sc.duration:
                    continue
                self._do_capture(spec, sender)
                self._schedule_capture(spec)
            elif kind == "pump":
                sender.pump(t)
                self._emit_packets(sender, t)
            elif kind == "arrival":
                msg, link = payload  # type: ignore[misc]
                self._on_arrival(msg, link, sender, t)
            elif kind == "ack":
                ack, link = payload  # type: ignore[misc]
                sender.on_ack(ack, link, t)
            elif kind == "finish":
                sender.pump(t)
                self._emit_packets(sender, t)
                break

        self._collect(metrics, sender)
        return metrics

    # -------------------------------------------------------------- generation
    def _schedule_capture(self, spec: StreamSpec) -> None:
        jitter = self._gen_rng.uniform(-spec.jitter, spec.jitter) if spec.jitter else 0.0
        next_t = self.now + spec.period + jitter
        if next_t < self.sc.duration:
            self._at(next_t, "capture", (spec,))

    def _do_capture(self, spec: StreamSpec, sender: DualConnSender) -> None:
        seq = self._next_stream_seq.get(spec.stream, 0)
        self._next_stream_seq[spec.stream] = seq + 1
        msg = Message(
            kind=spec.kind, stream=spec.stream, stream_seq=seq,
            size=spec.size, captured_at=self.now, ttl=spec.ttl,
        )
        if spec.kind is Kind.POINT and spec.ttl is not None:
            msg.deadline_at = self.now + spec.ttl
        self._messages[msg.msg_id] = msg
        sender.send(msg)

    # ------------------------------------------------------------- link output
    def _emit_packets(self, sender: DualConnSender, t: float) -> None:
        """Drain the sender's per-link ready work onto the simulated links."""
        # Messages moved into in_flight by the most recent pump get their
        # packet scheduled here; retransmissions reset the flag on requeue.
        for msg in list(sender.queue.in_flight.values()):
            if msg.scheduled:
                continue
            link = sender.links[msg.last_link]  # type: ignore[index]
            arrival, _service = link.transmit(msg.size, t)
            msg.scheduled = True
            if arrival is None:
                # Black-holed: no arrival event; release the window charge
                # immediately and let the RTO timer drive recovery.
                sender.on_packet_blackholed(msg, link)
                continue
            self._at(arrival, "arrival", (msg, link))

    def _on_arrival(self, msg: Message, link: Link,
                    sender: DualConnSender, t: float) -> None:
        if msg.msg_id not in sender.queue.in_flight:
            # Superseded/expired/acked before this delayed packet landed.
            return
        if msg.kind is Kind.POINT and not msg.fresh_at(t):
            # A reading whose freshness window elapsed in transit is not worth
            # handing to the application; the RTO/queue machinery drops it.
            sender.queue.in_flight.pop(msg.msg_id, None)
            sender._release_window(msg)
            msg.expired = True
            return
        ack = self.receiver.receive(msg, t)
        ack_t = t + link.ack_delay(self._gen_rng)
        self._at(ack_t, "ack", (ack, link))

    # ------------------------------------------------------------- evaluation
    def _collect(self, metrics: Metrics, sender: DualConnSender) -> None:
        records = self.receiver.delivered
        delivered_ids = {r.message.msg_id for r in records}

        metrics.generated = len(self._messages)
        metrics.delivered = len(delivered_ids)
        for msg in self._messages.values():
            k = msg.kind.value
            metrics.generated_by_kind[k] = metrics.generated_by_kind.get(k, 0) + 1
            if msg.msg_id in delivered_ids:
                metrics.delivered_by_kind[k] = metrics.delivered_by_kind.get(k, 0) + 1

        for rec in records:
            m = rec.message
            latency = rec.delivered_at - m.captured_at
            if m.kind is Kind.CONTROL:
                metrics.control_latencies.append(latency)
            elif m.kind is Kind.SEQ:
                metrics.seq_latencies.append(latency)
            else:
                metrics.point_latencies.append(latency)
                if rec.stale_on_arrival:
                    metrics.point_stale_delivered += 1
            metrics.goodput_bytes += m.size

        # Control guarantee: every control message must arrive.
        ctrl = [m for m in self._messages.values() if m.kind is Kind.CONTROL]
        metrics.control_missing = sum(1 for m in ctrl if m.msg_id not in delivered_ids)
        metrics.control_max_latency = max(
            (r.delivered_at - r.message.captured_at
             for r in records if r.message.kind is Kind.CONTROL),
            default=0.0,
        )

        # Expendable readings that were actually abandoned without delivery.
        # A point message flagged superseded while in flight still counts as
        # recovered if its in-flight packet landed before the RTO fired.
        metrics.point_expired_or_superseded = sum(
            1 for m in self._messages.values()
            if m.kind is Kind.POINT
            and not m.delivered
            and (m.expired or m.superseded)
        )

        # SEQ completeness per stream.
        for spec in self.sc.streams:
            if spec.kind is not Kind.SEQ:
                continue
            expected = self._next_stream_seq.get(spec.stream, 0)
            got = self.receiver.stream_next_seq(spec.stream)
            metrics.seq_gap_at_end += max(0, expected - got)

        c = sender.counters
        metrics.total_transmissions = c.transmissions
        metrics.retransmissions = c.retransmissions
        metrics.rto_timeouts = c.rto_timeouts
        metrics.duplicate_packets = self.receiver.duplicate_packets
        metrics.reordered_packets = self.receiver.reordered_packets
        metrics.bytes_on_fast = c.bytes_per_link.get(self.fast.name, 0)
        metrics.bytes_on_slow = c.bytes_per_link.get(self.slow.name, 0)
        metrics.queue_remaining = sender.queue.size
        metrics.peak_queue = sender.queue.peak_size
        metrics.wasted_transmissions = (
            c.point_skips_expired + c.point_skips_superseded
        )
        metrics.link_snapshots = [
            self.fast.estimator.snapshot(),
            self.slow.estimator.snapshot(),
        ]
