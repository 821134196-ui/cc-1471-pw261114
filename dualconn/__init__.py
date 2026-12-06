"""Dual-connection sender for a local data-acquisition client.

Pure-stdlib, event-driven implementation plus a simulation harness used to
evaluate the adaptive sender against fixed primary/backup and
remaining-time-routing baselines.
"""

from .model import Kind, Message
from .queue import TransportQueue
from .estimator import LinkEstimator, LinkState
from .links import Link, LinkSpec, Packet
from .receiver import Receiver
from .sender import DualConnSender
from .policies import AdaptivePolicy, FixedPrimaryBackupPolicy, RemainingTimePolicy
from .sim import Scenario, Simulator, Metrics

__all__ = [
    "Kind",
    "Message",
    "TransportQueue",
    "LinkEstimator",
    "LinkState",
    "Link",
    "LinkSpec",
    "Packet",
    "Receiver",
    "DualConnSender",
    "AdaptivePolicy",
    "FixedPrimaryBackupPolicy",
    "RemainingTimePolicy",
    "Scenario",
    "Simulator",
    "Metrics",
]
