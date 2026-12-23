import json
import tempfile
import unittest
from pathlib import Path

from load import read_profile, runtime_config, schedule, write_started


class ProfileTests(unittest.TestCase):
    def write_profile(self, directory, csv_text, meta=None):
        (directory / "profile.csv").write_text(csv_text)
        if meta is not None:
            (directory / "meta.json").write_text(json.dumps(meta))

    def test_reads_headerless_dataset_profile(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            self.write_profile(directory, "0\n2\n0\n", {"tick_s": 1, "columns": ["publish"]})
            self.assertEqual(read_profile(directory), [0, 2, 0])

    def test_accepts_historical_csv_and_missing_metadata(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            self.write_profile(directory, "t_offset_s,publish\n0,0\n1,2\n")
            self.assertEqual(read_profile(directory), [0, 2])
            self.assertEqual(list(schedule("t_offset_s,publish\n0,0\n1,2\n")), [(1, 1.0), (1, 1.5)])

    def test_dataset_metadata_requires_one_second_publish_column(self):
        cases = [
            {"tick_s": 2, "columns": ["publish"]},
            {"tick_s": 1, "columns": ["publish", "other"]},
            {"tick_s": 1, "columns": ["other"]},
        ]
        for meta in cases:
            with self.subTest(meta=meta), tempfile.TemporaryDirectory() as temporary:
                directory = Path(temporary)
                self.write_profile(directory, "0\n", meta)
                with self.assertRaises(ValueError):
                    read_profile(directory)

    def test_zero_profile_is_valid(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            self.write_profile(directory, "0\n0\n", {"tick_s": 1, "columns": ["publish"]})
            self.assertEqual(read_profile(directory), [0, 0])
            self.assertEqual(list(schedule("0\n0\n")), [])

    def test_runtime_environment_defaults_and_url_normalization(self):
        self.assertEqual(runtime_config({}), ("/run-data", "/run-data", "http://ingest:8080/events", 15))
        self.assertEqual(runtime_config({
            "PROFILE_DIR": "/profiles", "RESULT_DIR": "/results",
            "INGEST_URL": "http://ingest:8080", "WARMUP_S": "4",
        }), ("/profiles", "/results", "http://ingest:8080/events", 4))
        self.assertEqual(runtime_config({"INGEST_URL": "http://ingest:8080/events"})[2], "http://ingest:8080/events")
        self.assertEqual(runtime_config({"WARMUP_S": "70"})[3], 70)

    def test_started_marker_is_written_atomically_as_epoch_start(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            write_started(directory, 1234.5)
            self.assertEqual(json.loads((directory / "started.json").read_text()), {"start": 1234.5})
            self.assertFalse((directory / "started.tmp").exists())
