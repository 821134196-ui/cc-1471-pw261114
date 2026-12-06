"""End-to-end tests on the simulator, including the guarantee invariants."""

import unittest

from dualconn.links import LinkSpec
from dualconn.model import Kind
from dualconn.policies import (
    AdaptivePolicy,
    FixedPrimaryBackupPolicy,
    RemainingTimePolicy,
)
from dualconn.sim import Scenario, Simulator, StreamSpec
from experiments.scenarios import SCENARIOS

ALL_POLICIES = [
    AdaptivePolicy.name,
    FixedPrimaryBackupPolicy.name,
    RemainingTimePolicy.name,
]


def outage_scenario():
    return Scenario(
        name="t-outage",
        description="test",
        duration=4.0,
        fast=LinkSpec(name="fast", rate_bps=32_768, base_delay=0.03,
                      jitter=0.01, outages=[(1.0, 3.0)], seed=1),
        slow=LinkSpec(name="slow", rate_bps=4_096, base_delay=0.08,
                      jitter=0.005, seed=2),
        streams=[
            StreamSpec(Kind.CONTROL, "ctrl", period=1.0, size=128),
            StreamSpec(Kind.SEQ, "seq-a", period=0.25, size=256),
            StreamSpec(Kind.POINT, "pt", period=0.05, size=128, ttl=0.5),
        ],
        seed=7,
    )


class TestSimulatorInvariants(unittest.TestCase):
    def test_control_messages_never_lost(self):
        sc = outage_scenario()
        for policy in ALL_POLICIES:
            with self.subTest(policy=policy):
                m = Simulator(sc).run(policy)
                self.assertEqual(
                    m.control_missing, 0,
                    f"{policy}: {m.control_missing} control messages lost",
                )

    def test_seq_streams_delivered_without_gaps(self):
        sc = outage_scenario()
        for policy in ALL_POLICIES:
            with self.subTest(policy=policy):
                m = Simulator(sc).run(policy)
                self.assertEqual(m.seq_gap_at_end, 0)

    def test_adaptive_discards_stale_points_but_fixed_keeps_trying(self):
        sc = outage_scenario()
        adaptive = Simulator(sc).run(AdaptivePolicy.name)
        fixed = Simulator(sc).run(FixedPrimaryBackupPolicy.name)
        # The adaptive sender recognizes readings no longer worth recovering
        # and refuses to spend retransmissions on them.
        self.assertGreater(adaptive.point_expired_or_superseded, 0)
        self.assertGreater(adaptive.wasted_transmissions, 0)
        # The value-blind baseline retransmits stale point readings like any
        # other traffic and never records a value-based skip.
        self.assertEqual(fixed.wasted_transmissions, 0)

        # On the long stall scenario the value blindness of the fixed
        # baseline is visible in the retransmission budget: it keeps timing
        # out on the primary instead of moving traffic to the slow link.
        stall_sc = next(s for s in SCENARIOS if s.name == "S2-fast-stalls")
        a = Simulator(stall_sc).run(AdaptivePolicy.name)
        f = Simulator(stall_sc).run(FixedPrimaryBackupPolicy.name)
        self.assertGreater(f.retransmissions, 5 * a.retransmissions)
        self.assertGreater(f.rto_timeouts, 3 * a.rto_timeouts)
        self.assertGreater(a.bytes_on_slow, 0)
        self.assertEqual(f.bytes_on_slow, 0)

    def test_adaptive_uses_slow_link_during_outage(self):
        sc = outage_scenario()
        m = Simulator(sc).run(AdaptivePolicy.name)
        self.assertGreater(m.bytes_on_slow, 0)

    def test_all_scenarios_run_and_control_holds(self):
        for sc in SCENARIOS:
            for policy in ALL_POLICIES:
                with self.subTest(scenario=sc.name, policy=policy):
                    m = Simulator(sc).run(policy)
                    self.assertEqual(m.control_missing, 0)
                    self.assertEqual(m.seq_gap_at_end, 0)
                    self.assertGreater(m.delivered, 0)

    def test_remaining_time_reacts_to_blackhole_faster_than_fixed(self):
        # In the stall scenario the value-blind but estimator-aware policy
        # should time out fewer times than the fixed primary/backup.
        sc = next(s for s in SCENARIOS if s.name == "S2-fast-stalls")
        rt = Simulator(sc).run(RemainingTimePolicy.name)
        fx = Simulator(sc).run(FixedPrimaryBackupPolicy.name)
        self.assertLess(rt.rto_timeouts, fx.rto_timeouts)

    def test_metrics_are_deterministic(self):
        sc = outage_scenario()
        a = Simulator(sc).run(AdaptivePolicy.name)
        b = Simulator(sc).run(AdaptivePolicy.name)
        self.assertEqual((a.delivered, a.total_transmissions, a.rto_timeouts),
                         (b.delivered, b.total_transmissions, b.rto_timeouts))


if __name__ == "__main__":
    unittest.main()
