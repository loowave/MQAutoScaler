import unittest

import pandas as pd
from train_overload import build_run_rows


def rows(lag):
    result = []
    for t, value in enumerate(lag):
        t *= 5
        result.append({"t_offset_s": t, "metric": "mq:kafka_lag", "value": value,
                       "topic": "events-raw", "consumergroup": "enricher"})
        result.append({"t_offset_s": t, "metric": "mq:load_rps:rate30s", "value": 10, "name": "publish"})
    return result


class OverloadRowsTests(unittest.TestCase):
    def test_future_changes_do_not_change_causal_features(self):
        first = [0.0] * 25
        second = first.copy()
        second[10:13] = [100.0] * 3
        a = build_run_rows(rows(first), threshold=20)
        b = build_run_rows(rows(second), threshold=20)
        self.assertEqual(a.loc[0, "lag"], b.loc[0, "lag"])
        self.assertTrue(pd.isna(a.loc[0, "lag_trend_15s"]))
        self.assertTrue(pd.isna(b.loc[0, "lag_trend_15s"]))
        self.assertEqual(a.loc[0, "label"], 0)
        self.assertEqual(b.loc[0, "label"], 1)

    def test_run_endpoints_without_complete_horizon_are_excluded(self):
        frame = build_run_rows(rows([0.0] * 12))
        self.assertTrue(frame.empty)

    def test_missing_lag_target_window_is_excluded(self):
        source = rows([0.0] * 25)
        source = [r for r in source if not (r["metric"] == "mq:kafka_lag" and r["t_offset_s"] == 55)]
        frame = build_run_rows(source)
        self.assertNotIn(0, frame.index)
        self.assertIn(60, frame.index)

    def test_other_consumer_is_ignored(self):
        source = rows([0.0] * 25)
        source.append({"t_offset_s": 0, "metric": "mq:kafka_lag", "value": 500,
                       "topic": "other", "consumergroup": "other"})
        self.assertEqual(build_run_rows(source).loc[0, "lag"], 0)


if __name__ == "__main__":
    unittest.main()
