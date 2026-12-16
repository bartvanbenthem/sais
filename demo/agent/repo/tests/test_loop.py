import unittest

from autoscaler.decide import PoolLimits
from autoscaler.loop import step
from autoscaler.query import QUEUE_DEPTH
from tests.fake_prometheus import FakePrometheus

LIMITS = PoolLimits(min_replicas=2, max_replicas=10)


class TestLoop(unittest.TestCase):
    def test_scales_out_a_busy_cluster(self):
        prometheus = FakePrometheus()
        prometheus.add(QUEUE_DEPTH, {"cluster": "usw-dedicated-3", "pool": "a"}, 30)
        prometheus.add(QUEUE_DEPTH, {"cluster": "usw-dedicated-3", "pool": "b"}, 26)
        self.assertEqual(step(prometheus, "usw-dedicated-3", 2, LIMITS).replicas, 7)


if __name__ == "__main__":
    unittest.main()
