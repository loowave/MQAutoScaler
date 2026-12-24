import unittest
from pathlib import Path

from mqsim.dataset import LongRecord

from calibrate_sim import (
    StandRun,
    choose_one_per_profile,
    merge_records,
    split_roles,
)


def stand_run(profile, role, run_id, value=1.0):
    record = LongRecord(run_id, "stand", 30.0, "mq:test", value, (("topic", "x"),))
    return StandRun(profile, role, run_id, Path(run_id), (record,), {})


class CalibrateSimTests(unittest.TestCase):
    def test_role_split_keeps_fit_and_validation_disjoint(self):
        runs = [stand_run("train", "fit", "fit-a"), stand_run("held", "validation", "val-a")]
        fit, validation = split_roles(runs)
        self.assertEqual([run.profile for run in fit], ["train"])
        self.assertEqual([run.profile for run in validation], ["held"])

    def test_merge_preserves_each_run_records(self):
        runs = [stand_run("a", "fit", "run-a"), stand_run("b", "validation", "run-b", 2.0)]
        merged = merge_records(runs)
        self.assertEqual([record.run_id for record in merged], ["run-a", "run-b"])
        self.assertEqual([record.t_offset_s for record in merged], [30.0, 30.0])

    def test_selection_is_stable_and_returns_one_run_per_profile(self):
        runs = [
            stand_run("a", "fit", "a-02"),
            stand_run("a", "fit", "a-01"),
            stand_run("b", "validation", "b-01"),
        ]
        selected = choose_one_per_profile(runs)
        self.assertEqual([(run.profile, run.run_id) for run in selected], [("a", "a-01"), ("b", "b-01")])


if __name__ == "__main__":
    unittest.main()
