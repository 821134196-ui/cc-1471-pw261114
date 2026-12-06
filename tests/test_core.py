"""Unit tests for the queue / estimator / receiver semantics."""

import unittest

from dualconn.model import Kind, Message
from dualconn.queue import TransportQueue
from dualconn.estimator import LinkEstimator, LinkState
from dualconn.receiver import Receiver


def make(kind, stream, seq, now, ttl=None, size=100):
    return Message(kind=kind, stream=stream, stream_seq=seq,
                   size=size, captured_at=now, ttl=ttl)


class TestTransportQueue(unittest.TestCase):
    def test_priority_ordering(self):
        q = TransportQueue()
        q.enqueue(make(Kind.POINT, "p", 0, 0.0))
        q.enqueue(make(Kind.SEQ, "s", 0, 0.0))
        q.enqueue(make(Kind.CONTROL, "c", 0, 0.0))
        order = [q.pop_ready(0.0).kind for _ in range(3)]
        self.assertEqual(order, [Kind.CONTROL, Kind.SEQ, Kind.POINT])

    def test_point_supersession_in_queue(self):
        q = TransportQueue()
        m0 = make(Kind.POINT, "p", 0, 0.0, ttl=1.0)
        m1 = make(Kind.POINT, "p", 1, 0.1, ttl=1.0)
        q.enqueue(m0)
        evicted = q.enqueue(m1)
        self.assertEqual(evicted, [m0])
        self.assertTrue(m0.superseded)
        got = q.pop_ready(0.2)
        self.assertEqual(got.msg_id, m1.msg_id)
        self.assertEqual(q.dropped_superseded, 1)
        self.assertEqual(q.size, 1)  # m1 moved to in-flight

    def test_point_supersession_in_flight_keeps_original_transmission(self):
        q = TransportQueue()
        m0 = make(Kind.POINT, "p", 0, 0.0, ttl=1.0)
        q.enqueue(m0)
        inflight = q.pop_ready(0.0)
        m1 = make(Kind.POINT, "p", 1, 0.1, ttl=1.0)
        evicted = q.enqueue(m1)
        self.assertEqual(evicted, [m0])
        self.assertIn(m0.msg_id, q.in_flight)  # current txn not aborted
        # After RTO the superseded original is dropped without retransmission;
        # the newer value remains and is the only thing sent next.
        q.requeue(inflight)
        got = q.pop_ready(0.2)
        self.assertEqual(got.msg_id, m1.msg_id)
        self.assertEqual(q.dropped_superseded, 1)

    def test_ttl_expiry(self):
        q = TransportQueue()
        m = make(Kind.POINT, "p", 0, 0.0, ttl=0.5)
        q.enqueue(m)
        self.assertIsNone(q.pop_ready(0.6))
        self.assertEqual(q.dropped_expired, 1)
        self.assertTrue(m.expired)

    def test_inflight_expiry_sweep(self):
        q = TransportQueue()
        m = make(Kind.POINT, "p", 0, 0.0, ttl=0.5)
        q.enqueue(m)
        q.pop_ready(0.0)
        swept = q.sweep_expired(0.6)
        self.assertEqual(swept, [m])
        self.assertEqual(q.size, 0)

    def test_control_and_seq_never_expire_or_supersede(self):
        q = TransportQueue()
        c = make(Kind.CONTROL, "c", 0, 0.0)
        s = make(Kind.SEQ, "s", 0, 0.0)
        q.enqueue(c)
        q.enqueue(s)
        q.sweep_expired(100.0)
        self.assertEqual(q.size, 2)
        self.assertFalse(c.superseded or c.expired)


class TestEstimator(unittest.TestCase):
    def test_rtt_smoothing_and_rto_growth(self):
        est = LinkEstimator("x", nominal_rtt=0.1, nominal_rate_bps=1000)
        first_rto = est.rto
        est.on_rtt(0.1, 0.2, 500)
        est.on_rtt(0.3, 0.4, 500)
        self.assertGreater(est.srtt, 0.1)
        est.note_rto(0.5)
        self.assertGreater(est.rto, first_rto)
        self.assertGreaterEqual(est.rto_events, 1)

    def test_stall_detection_and_recovery(self):
        est = LinkEstimator("x", nominal_rtt=0.1, nominal_rate_bps=1000,
                            stall_window=0.5)
        est.on_rtt(0.1, 1.0, 100)
        self.assertEqual(est.refresh_state(1.2), LinkState.UP)
        self.assertEqual(est.refresh_state(1.6), LinkState.STALLED)
        est.on_rtt(0.12, 1.7, 100)
        self.assertEqual(est.refresh_state(1.7), LinkState.UP)

    def test_down_state(self):
        est = LinkEstimator("x", nominal_rtt=0.1, nominal_rate_bps=1000)
        est.mark_down(1.0, 2.0)
        self.assertFalse(est.available(1.5))
        self.assertEqual(est.refresh_state(2.1), LinkState.UP)

    def test_delivery_rate_window(self):
        est = LinkEstimator("x", nominal_rtt=0.1, nominal_rate_bps=10_000)
        est.on_rtt(0.1, 0.1, 1000)
        est.on_rtt(0.1, 0.6, 1000)
        rate = est.delivery_rate_bps(0.6)
        self.assertGreater(rate, 1000)
        # After the window empties, cold-start nominal rate is used.
        self.assertEqual(est.delivery_rate_bps(5.0), 10_000)


class TestReceiver(unittest.TestCase):
    def test_ordered_stream_reorder_buffer(self):
        r = Receiver()
        m0 = make(Kind.SEQ, "s", 0, 0.0)
        m1 = make(Kind.SEQ, "s", 1, 0.1)
        r.receive(m1, 0.15)               # gap: nothing released yet
        self.assertEqual(len(r.delivered), 0)
        r.receive(m0, 0.2)                # gap closes, both released in order
        seqs = [d.message.stream_seq for d in r.delivered]
        self.assertEqual(seqs, [0, 1])

    def test_duplicate_detection(self):
        r = Receiver()
        m0 = make(Kind.SEQ, "s", 0, 0.0)
        r.receive(m0, 0.1)
        r.receive(m0, 0.2)
        self.assertEqual(r.duplicate_packets, 1)
        self.assertEqual(len(r.delivered), 1)

    def test_sack_content(self):
        r = Receiver()
        r.receive(make(Kind.SEQ, "s", 1, 0.1), 0.15)
        ack = r.receive(make(Kind.SEQ, "s", 2, 0.2), 0.25)
        self.assertEqual(ack.cumulative, 0)
        self.assertEqual(set(ack.sacks), {1, 2})

    def test_point_stream_accepts_ooo_and_flags_stale(self):
        r = Receiver()
        r.receive(make(Kind.POINT, "p", 2, 0.2), 0.25)  # newest first
        r.receive(make(Kind.POINT, "p", 1, 0.1), 0.3)
        r.receive(make(Kind.POINT, "p", 0, 0.0), 0.35)
        self.assertEqual(len(r.delivered), 3)          # nothing blocked
        stale = [d for d in r.delivered if d.stale_on_arrival]
        self.assertEqual({d.message.stream_seq for d in stale}, {0, 1})

    def test_cross_link_retransmit_is_duplicate_and_sacked(self):
        # A packet sent on the fast link is delayed; the RTO retransmission
        # crosses to the slow link and lands first, then the original arrives.
        r = Receiver()
        original = make(Kind.SEQ, "s", 0, 0.0)
        original.last_link = "fast"
        retransmitted = make(Kind.SEQ, "s", 0, 0.0)
        retransmitted.msg_id = original.msg_id
        retransmitted.last_link = "slow"
        ack1 = r.receive(retransmitted, 0.2)
        self.assertEqual(len(r.delivered), 1)
        self.assertEqual(ack1.cumulative, 1)
        ack2 = r.receive(original, 0.35)
        self.assertEqual(r.duplicate_packets, 1)
        self.assertEqual(len(r.delivered), 1)          # application sees one
        self.assertEqual(ack2.cumulative, 1)           # SACK says: already got it


if __name__ == "__main__":
    unittest.main()
