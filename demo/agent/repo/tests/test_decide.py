import unittest

from autoscaler.decide import Decision, PoolLimits, decide

LIMITS = PoolLimits(min_replicas=2, max_replicas=10)


class TestDecide(unittest.TestCase):
    def test_scales_out_with_the_queue(self):
        self.assertEqual(decide(2, 40, LIMITS), Decision(5, "scale out: queue 40"))

    def test_stays_within_the_pool(self):
        self.assertEqual(decide(2, 1000, LIMITS).replicas, 10)
        self.assertEqual(decide(5, 0, LIMITS).replicas, 2)

    def test_holds_without_metrics(self):
        self.assertEqual(decide(3, None, LIMITS), Decision(3, "no metrics: holding"))


if __name__ == "__main__":
    unittest.main()
