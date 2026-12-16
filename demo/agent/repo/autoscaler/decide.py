"""How many replicas a Dedicated cluster's queue asks for."""

import math
from dataclasses import dataclass
from typing import Optional

#: Requests one replica works through before the queue grows.
TARGET_QUEUE_PER_REPLICA = 8


@dataclass(frozen=True)
class PoolLimits:
    min_replicas: int
    max_replicas: int


@dataclass(frozen=True)
class Decision:
    replicas: int
    reason: str


def decide(current: int, queue_depth: Optional[float], limits: PoolLimits) -> Decision:
    """The replicas for a queue depth, within the pool's limits. Without a
    queue depth the autoscaler can't decide and keeps what there is."""
    if queue_depth is None:
        return Decision(current, "no metrics: holding")
    wanted = math.ceil(queue_depth / TARGET_QUEUE_PER_REPLICA)
    replicas = max(limits.min_replicas, min(limits.max_replicas, wanted))
    if replicas > current:
        return Decision(replicas, f"scale out: queue {queue_depth:g}")
    if replicas < current:
        return Decision(replicas, f"scale in: queue {queue_depth:g}")
    return Decision(current, "steady")
