import unittest

from load import schedule
from run import series_points


class PilotTests(unittest.TestCase):
    def test_schedule_respects_second_boundaries_and_zero(self):
        points = list(schedule("t_offset_s,publish\n0,2\n1,0\n2,3\n"))
        self.assertEqual(len(points), 5)
        self.assertEqual([second for second, _ in points], [0, 0, 2, 2, 2])
        self.assertTrue(all(second <= due < second + 1 for second, due in points))

    def test_invalid_profiles_are_rejected(self):
        for body in ("0,-1", "1,3", "0,1.5", "0,1\n2,3", "0,1,2"):
            with self.subTest(body=body), self.assertRaises(ValueError):
                list(schedule("t_offset_s,publish\n" + body))

    def test_prometheus_points_keep_labels_and_relative_time(self):
        rows = list(series_points(
            [{"metric": {"topic": "events-raw"}, "values": [[105, "2"], [110, "NaN"]]}],
            "p1", 100, "queue_lag", "messages",
        ))
        self.assertEqual([r["t_offset_s"] for r in rows], [5, 10])
        self.assertEqual(rows[0]["topic"], "events-raw")
        self.assertEqual(rows[0]["value"], 2)
        self.assertIsNone(rows[1]["value"])
