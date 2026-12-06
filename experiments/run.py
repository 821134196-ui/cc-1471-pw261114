#!/usr/bin/env python3
"""Run all policies over the controlled scenarios and print a comparison.

Usage:
    python -m experiments.run            # full report
    python -m experiments.run --csv      # machine-readable output
"""

from __future__ import annotations

import argparse
import csv
import io
import sys

from dualconn.policies import (
    AdaptivePolicy,
    FixedPrimaryBackupPolicy,
    RemainingTimePolicy,
)
from dualconn.sim import Metrics, Simulator
from experiments.scenarios import SCENARIOS

POLICY_ORDER = [
    AdaptivePolicy.name,
    FixedPrimaryBackupPolicy.name,
    RemainingTimePolicy.name,
]

_FIELDS = [
    "scenario", "policy", "generated", "delivered",
    "control_generated", "control_delivered", "control_missing",
    "control_max_latency_ms", "point_stale_delivered",
    "point_expired_or_superseded", "seq_gap_at_end",
    "total_transmissions", "retransmissions", "rto_timeouts",
    "duplicate_packets", "reordered_packets", "wasted_transmissions",
    "bytes_on_fast", "bytes_on_slow", "goodput_bytes",
    "median_control_latency_ms", "median_seq_latency_ms",
    "median_point_latency_ms", "queue_remaining", "peak_queue",
]


def _median(xs: list[float]) -> float:
    if not xs:
        return 0.0
    s = sorted(xs)
    mid = len(s) // 2
    return s[mid] if len(s) % 2 else (s[mid - 1] + s[mid]) / 2


def flatten(m: Metrics) -> dict:
    return {
        "scenario": m.scenario,
        "policy": m.policy,
        "generated": m.generated,
        "delivered": m.delivered,
        "control_generated": m.generated_by_kind.get("control", 0),
        "control_delivered": m.delivered_by_kind.get("control", 0),
        "control_missing": m.control_missing,
        "control_max_latency_ms": round(1000 * m.control_max_latency, 1),
        "point_stale_delivered": m.point_stale_delivered,
        "point_expired_or_superseded": m.point_expired_or_superseded,
        "seq_gap_at_end": m.seq_gap_at_end,
        "total_transmissions": m.total_transmissions,
        "retransmissions": m.retransmissions,
        "rto_timeouts": m.rto_timeouts,
        "duplicate_packets": m.duplicate_packets,
        "reordered_packets": m.reordered_packets,
        "wasted_transmissions": m.wasted_transmissions,
        "bytes_on_fast": m.bytes_on_fast,
        "bytes_on_slow": m.bytes_on_slow,
        "goodput_bytes": m.goodput_bytes,
        "median_control_latency_ms": round(1000 * _median(m.control_latencies), 1),
        "median_seq_latency_ms": round(1000 * _median(m.seq_latencies), 1),
        "median_point_latency_ms": round(1000 * _median(m.point_latencies), 1),
        "queue_remaining": m.queue_remaining,
        "peak_queue": m.peak_queue,
    }


def run_all() -> list[Metrics]:
    results: list[Metrics] = []
    for sc in SCENARIOS:
        for policy_name in POLICY_ORDER:
            # Fresh simulator per run: links, receiver and RNG must reset.
            results.append(Simulator(sc).run(policy_name))
    return results


def print_report(results: list[Metrics]) -> None:
    by_scenario: dict[str, list[Metrics]] = {}
    for m in results:
        by_scenario.setdefault(m.scenario, []).append(m)

    descriptions = {s.name: s.description for s in SCENARIOS}
    for name, group in by_scenario.items():
        print("=" * 112)
        print(f"{name}: {descriptions[name]}")
        print("-" * 112)
        print(f"{'policy':>22} | {'control':>9} | {'delivery':>9} | {'stale':>8} | "
              f"{'rtx':>5} | {'rto':>5} | {'dup':>4} | {'waste':>6} | slow-link load")
        for m in group:
            print(m.as_row())
        print()
        for m in group:
            snaps = {s["link"]: s for s in m.link_snapshots}
            fast = snaps.get("fast", {})
            print(f"  {m.policy:>22}: "
                  f"ctrl-median={flatten(m)['median_control_latency_ms']}ms "
                  f"ctrl-max={flatten(m)['control_max_latency_ms']}ms  "
                  f"pt-median={flatten(m)['median_point_latency_ms']}ms  "
                  f"seq-gap={m.seq_gap_at_end}  "
                  f"fast[state={fast.get('state')} srtt={fast.get('srtt_ms')}ms "
                  f"rto-events={fast.get('rto_events')}]  "
                  f"peak-queue={m.peak_queue} remaining={m.queue_remaining}")
        print()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--csv", action="store_true", help="emit CSV instead of a report")
    args = parser.parse_args(argv)
    results = run_all()
    if args.csv:
        buf = io.StringIO()
        writer = csv.DictWriter(buf, fieldnames=_FIELDS)
        writer.writeheader()
        for m in results:
            writer.writerow(flatten(m))
        sys.stdout.write(buf.getvalue())
    else:
        print_report(results)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
