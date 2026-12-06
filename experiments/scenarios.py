"""Controlled experiment scenarios.

All scenarios share the same traffic mix and link capacities; only the
channel impairment pattern changes, so policy differences are attributable
to the impairment being exercised.

Traffic (10 s acquisition run)
------------------------------
* ``ctrl``  CONTROL  128 B every 1.0 s   — cannot be skipped, must stay ordered
* ``seq-a`` SEQ      256 B every 0.25 s  — dependent readings, ordered
* ``pt-temp`` POINT  128 B every 0.05 s, TTL 0.8 s — superseding, freshness-bounded
* ``pt-vib``  POINT  128 B every 0.05 s, TTL 0.5 s — superseding, freshness-bounded

Links
-----
* fast: 32 KB/s, 30 ms one-way delay — high throughput, intermittent trouble
* slow:  4 KB/s, 80 ms one-way delay — tiny throughput, always available
"""

from __future__ import annotations

from dualconn.links import LinkSpec
from dualconn.model import Kind
from dualconn.sim import Scenario, StreamSpec

DURATION = 10.0

FAST_BASE = dict(rate_bps=32_768, base_delay=0.030, jitter=0.010, seed=101)
SLOW_BASE = dict(rate_bps=4_096, base_delay=0.080, jitter=0.005, seed=202)

STREAMS = [
    StreamSpec(Kind.CONTROL, "ctrl", period=1.0, size=128),
    StreamSpec(Kind.SEQ, "seq-a", period=0.25, size=256, jitter=0.01),
    StreamSpec(Kind.POINT, "pt-temp", period=0.05, size=128, ttl=0.8, jitter=0.004),
    StreamSpec(Kind.POINT, "pt-vib", period=0.05, size=128, ttl=0.5, jitter=0.004),
]


def _scenario(name: str, description: str, *,
              outages=None, blackholes=None,
              reorder_prob=0.0, reorder_extra=0.0,
              fast_overrides=None, seed=42) -> Scenario:
    fast_kwargs = {**FAST_BASE, "name": "fast",
                   "outages": outages or [],
                   "blackholes": blackholes or [],
                   "reorder_prob": reorder_prob,
                   "reorder_extra_delay": reorder_extra}
    if fast_overrides:
        fast_kwargs.update(fast_overrides)
    fast = LinkSpec(**fast_kwargs)
    slow = LinkSpec(name="slow", **SLOW_BASE)
    return Scenario(
        name=name, description=description, duration=DURATION,
        fast=fast, slow=slow, streams=STREAMS, seed=seed,
        window_bytes=4096,
    )


SCENARIOS = [
    _scenario(
        "S1-clean",
        "Clean channels: isolates baseline ordering, queue and estimator behavior.",
    ),
    _scenario(
        "S2-fast-stalls",
        "Fast link stalls repeatedly (3 blackholes, 0.8-1.5 s): intermittent pauses "
        "the sender must detect via RTO, while the slow link keeps flowing.",
        blackholes=[(2.0, 3.2), (5.0, 6.5), (8.0, 9.0)],
    ),
    _scenario(
        "S3-fast-outage",
        "Explicit 3 s carrier outage on the fast link (3.0-6.0 s): link-layer "
        "reports DOWN; control traffic must survive entirely on the slow link.",
        outages=[(3.0, 6.0)],
    ),
    _scenario(
        "S4-reorder",
        "Heavy delay jitter and 35% reordering on the fast link: extra delay "
        "stays inside the RTO window so delayed originals interact with "
        "retransmit timers and the slow-link backup, exercising the receiver "
        "reorder buffer, SACK feedback and duplicate suppression.",
        reorder_prob=0.35, reorder_extra=0.09,
        fast_overrides={"jitter": 0.02},
    ),
    _scenario(
        "S5-mixed",
        "Worst case combined: outage + blackhole + reordering together, including "
        "a blackhole late in the run when queues are deepest.",
        outages=[(3.5, 5.0)],
        blackholes=[(1.5, 2.3), (7.5, 8.6)],
        reorder_prob=0.2, reorder_extra=0.12,
        fast_overrides={"jitter": 0.02},
    ),
]
