"""Reads the autoscaler's inputs from Prometheus."""

from typing import Optional, Protocol

from autoscaler.query import queue_depth_query


class Prometheus(Protocol):
    def query(self, promql: str) -> list[float]:
        """The values of the series an instant query returns (empty: no series)."""


def queue_depth(prometheus: Prometheus, cluster: str) -> Optional[float]:
    """The cluster's queue depth; None when Prometheus has no series for it."""
    values = prometheus.query(queue_depth_query(cluster))
    if not values:
        return None
    return sum(values)
