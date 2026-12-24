import unittest

from simulate import profile_producers, trailing_rate


class SimulatorProfileTests(unittest.TestCase):
    def test_constant_intervals_cover_exactly_the_nonzero_seconds(self):
        periods = profile_producers([20, 20, 0, 40, 0])
        self.assertEqual([(p["start"], p["stop"], p["rate"]) for p in periods],
                         [(0, 2, 20), (3, 4, 40)])

    def test_trailing_rate_uses_only_the_previous_thirty_seconds(self):
        counts = {0: 999, 1: 30, 30: 60, 31: 120}
        self.assertEqual(trailing_rate(counts, end=30), 3)
        self.assertEqual(trailing_rate(counts, end=31), 6)
