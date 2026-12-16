"""PromQL for the autoscaler's inputs."""

#: Requests waiting for a replica, per pool.
QUEUE_DEPTH = "redwood_dedicated_queue_depth"


def queue_depth_query(cluster: str) -> str:
    """The total queue depth of one Dedicated cluster's pools."""
    return f'sum({QUEUE_DEPTH}{{cluster="{cluster}"}})'
