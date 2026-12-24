import json
import unittest
from unittest.mock import patch

from export_k8s import parse_timestamp, query_range


class ExportK8sTests(unittest.TestCase):
    def test_parse_timestamp_accepts_epoch_and_iso(self):
        self.assertEqual(parse_timestamp("123.5"), 123.5)
        self.assertEqual(parse_timestamp("1970-01-01T00:02:03Z"), 123)

    @patch("export_k8s.urlopen")
    def test_query_range_keeps_labels_and_nulls_nonfinite_values(self, urlopen):
        payload = {
            "status": "success",
            "data": {"result": [{
                "metric": {"__name__": "mq:load_rps:rate30s", "name": "publish"},
                "values": [[105, "2.5"], [110, "NaN"]],
            }, {
                "metric": {"__name__": "mq:other"}, "values": [[105, "1"]],
            }]},
        }
        response = unittest.mock.MagicMock()
        response.__enter__.return_value = response
        response.__exit__.return_value = False
        response.read.return_value = json.dumps(payload).encode()
        urlopen.return_value = response

        rows = query_range("http://prom", 100, 110, manifest=["mq:load_rps:rate30s"])

        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0]["name"], "publish")
        self.assertEqual(rows[0]["backend"], "stand")
        self.assertEqual(rows[0]["t_offset_s"], 5)
        self.assertEqual(rows[0]["value"], 2.5)
        self.assertIsNone(rows[1]["value"])


if __name__ == "__main__":
    unittest.main()
