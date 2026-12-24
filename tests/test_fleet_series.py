import random
import unittest

from fleet_series import add_rollup, add_sample, means


def sample(cpu, disk=None):
    return {"cpu": {"pct": cpu}, "disks": [{"mount": "/", "pct": disk}] if disk is not None else [], "net": [{"rx_bps": 8, "tx_bps": 2}]}


class Series(unittest.TestCase):
    def test_an_hour_from_rollups_equals_the_hour_from_samples(self):
        rng = random.Random(7)
        times = sorted(rng.sample(range(7200), 150))
        from_samples, five_minutes, from_rollups = {}, {}, {}
        for ts in times:
            payload = sample(rng.randint(0, 100), rng.choice([None, 40, 90]))
            add_sample(from_samples, ts, 3600, payload)
            add_sample(five_minutes, ts, 300, payload)
        for ts, metrics in five_minutes.items():
            add_rollup(from_rollups, ts, 3600, metrics)
        self.assertEqual(means(from_rollups), means(from_samples))
        self.assertEqual(len(means(from_samples)[1]), 2)

    def test_a_metric_missing_in_one_bucket_is_none_there(self):
        totals = {}
        add_sample(totals, 0, 300, sample(10))
        add_sample(totals, 300, 300, sample(20, 55))
        keys, points = means(totals)
        self.assertIn("disk_root.pct", keys)
        self.assertEqual([p["disk_root.pct"] for p in points], [None, 55.0])

    def test_one_metric_or_its_group_can_be_asked_for(self):
        totals = {}
        add_sample(totals, 0, 300, sample(10, 55))
        self.assertEqual(means(totals, "net")[0], ["net.rx_bps", "net.tx_bps"])
        self.assertEqual(means(totals, "cpu.pct")[0], ["cpu.pct"])


if __name__ == "__main__":
    unittest.main()
