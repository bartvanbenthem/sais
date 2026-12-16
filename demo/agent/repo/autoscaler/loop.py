"""One step of the autoscaler's loop."""

from autoscaler.decide import Decision, PoolLimits, decide
from autoscaler.metrics import Prometheus, queue_depth


def step(prometheus: Prometheus, cluster: str, current: int, limits: PoolLimits) -> Decision:
    """Reads the cluster's queue depth and decides its replicas."""
    return decide(current, queue_depth(prometheus, cluster), limits)
