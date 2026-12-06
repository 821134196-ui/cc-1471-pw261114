"""Tests for sender-side mechanisms: SACK suppression, value-aware RTO,
window release on blackhole and priority scheduling."""

import unittest

from dualconn.links import Link, LinkSpec
from dualconn.model import Kind, Message
from dualconn.policies import AdaptivePolicy
from dualconn.receiver import Ack, Receiver
from dualconn.sender import DualConnSender


def make(kind, stream, seq, now, ttl=None, size=100):
    return Message(kind=kind, stream=stream, stream_seq=seq,
                   size=size, captured_at=now, ttl=ttl)


def build_sender():
    fast = Link(LinkSpec(name="fast", rate_bps=32_768, base_delay=0.03,
                         jitter=0.0, seed=1), stall_window=0.6)
    slow = Link(LinkSpec(name="slow", rate_bps=4_096, base_delay=0.08,
                         jitter=0.0, seed=2), stall_window=0.6)
    receiver = Receiver()
    policy = AdaptivePolicy(fast, slow)
    sender = DualConnSender(fast, slow, policy, receiver, window_bytes=4096)
    return sender, fast, slow, receiver


class TestSenderMechanisms(unittest.TestCase):
    def test_sack_suppresses_retransmission_after_cross_link_delivery(self):
        sender, fast, slow, receiver = build_sender()
        msg = make(Kind.SEQ, "seq-a", 0, 0.0)
        sender.send(msg)
        sender.pump(0.01)
        self.assertIn(msg.msg_id, sender.queue.in_flight)

        # Simulate delivery on the slow link: receiver emits a cumulative ack.
        ack = receiver.receive(msg, 0.2)
        sender.on_ack(ack, slow, 0.3)
        self.assertNotIn(msg.msg_id, sender.queue.in_flight)
        self.assertIn(0, sender._acked_stream_seqs["seq-a"])

        # A later RTO for the same stream sequence (e.g. a duplicate packet
        # context) must be suppressed rather than retransmitted.
        dup = make(Kind.SEQ, "seq-a", 0, 0.0)
        sender.queue.in_flight[dup.msg_id] = dup
        dup.last_link = "fast"
        dup.rto_deadline = 0.5
        rto_before = sender.counters.rto_timeouts
        sender.pump(0.5)
        self.assertEqual(sender.counters.rto_timeouts, rto_before + 1)
        self.assertEqual(sender.counters.retransmissions, 0)
        self.assertNotIn(dup.msg_id, sender.queue.in_flight)

    def test_adaptive_skips_superseded_point_on_rto(self):
        sender, fast, slow, receiver = build_sender()
        old = make(Kind.POINT, "pt", 0, 0.0, ttl=1.0)
        sender.send(old)
        sender.pump(0.01)
        new = make(Kind.POINT, "pt", 1, 0.1, ttl=1.0)
        sender.send(new)
        self.assertTrue(old.superseded)
        # RTO fires for the old in-flight reading.
        old.rto_deadline = 0.3
        sender.pump(0.3)
        self.assertEqual(sender.counters.point_skips_superseded, 1)
        self.assertEqual(sender.counters.retransmissions, 0)
        self.assertNotIn(old.msg_id, sender.queue.in_flight)

    def test_adaptive_skips_expired_point_on_rto(self):
        sender, fast, slow, receiver = build_sender()
        msg = make(Kind.POINT, "pt", 0, 0.0, ttl=0.5)
        sender.send(msg)
        sender.pump(0.01)
        # RTO fires exactly as the TTL boundary passes; the RTO path must
        # refuse the retransmission rather than enqueue a stale reading.
        msg.rto_deadline = 0.51
        sender.pump(0.51)
        self.assertEqual(sender.counters.point_skips_expired, 1)
        self.assertEqual(sender.counters.retransmissions, 0)
        self.assertTrue(msg.expired)

    def test_control_is_retransmitted_indefinitely(self):
        sender, fast, slow, receiver = build_sender()
        msg = make(Kind.CONTROL, "ctrl", 0, 0.0)
        sender.send(msg)
        sender.pump(0.01)
        self.assertIn(msg.msg_id, sender.queue.in_flight)
        attempts_seen = {msg.attempts}
        # Fire many RTO cycles; control must never be given up on.
        for t in (0.2, 0.5, 1.0, 2.0, 5.0, 9.0):
            msg.rto_deadline = t
            sender.pump(t + 0.01)
            attempts_seen.add(msg.attempts)
        self.assertGreaterEqual(msg.attempts, 6)
        self.assertFalse(msg.expired)
        self.assertFalse(msg.superseded)

    def test_blackhole_releases_window_without_waiting_for_rto(self):
        sender, fast, slow, receiver = build_sender()
        big = make(Kind.SEQ, "seq-a", 0, 0.0, size=2048)
        ctrl = make(Kind.CONTROL, "ctrl", 0, 0.0, size=128)
        sender.send(big)
        sender.pump(0.01)
        self.assertEqual(sender.outstanding_bytes("fast"), 2048)
        sender.on_packet_blackholed(big, fast)
        self.assertEqual(sender.outstanding_bytes("fast"), 0)
        # The queued control message can now use the freed window immediately.
        sender.send(ctrl)
        sender.pump(0.02)
        self.assertEqual(ctrl.last_link, "fast")


if __name__ == "__main__":
    unittest.main()
