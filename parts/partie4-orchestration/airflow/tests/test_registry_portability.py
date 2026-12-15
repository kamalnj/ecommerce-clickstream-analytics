import sys
import json
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(
    0,
    str(Path(__file__).resolve().parents[1] / "scripts")
)

import pipeline_utils as p


class TestRegistryPortability(unittest.TestCase):

    def setUp(self):
        self.zero_offsets = {"0": 0, "1": 0, "2": 0}

    @patch.object(p, "source_csv_fingerprint", return_value="test_hash")
    @patch.object(p, "hdfs_exists", return_value=True)
    @patch.object(p, "get_kafka_offsets")
    @patch.object(p.subprocess, "run")
    def test_existing_registry(self, run, offsets, exists, fingerprint):
        p.initialize_ingestion_registry()

        run.assert_not_called()
        offsets.assert_not_called()

    @patch.object(p, "source_csv_fingerprint", return_value="test_hash")
    @patch.object(p, "hdfs_exists", return_value=False)
    @patch.object(p, "get_kafka_offsets")
    @patch.object(p, "run_command")
    @patch.object(p.subprocess, "run")
    def test_fresh_installation(
        self, run, command, offsets, exists, fingerprint
    ):
        offsets.return_value = self.zero_offsets

        p.initialize_ingestion_registry()

        metadata = json.loads(run.call_args.kwargs["input"])

        self.assertEqual(metadata["initial_cursor"], 0)
        self.assertEqual(
            metadata["initial_kafka_offsets"],
            self.zero_offsets
        )
        self.assertEqual(metadata["total_events"], 200000)
        self.assertEqual(
            metadata["initialization"],
            "fresh_installation"
        )
        self.assertEqual(metadata["historical_replay_events"], 0)

        command.assert_called_once()
        run.assert_called_once()

    @patch.object(p, "source_csv_fingerprint", return_value="test_hash")
    @patch.object(p, "hdfs_exists", return_value=False)
    @patch.object(p, "get_kafka_offsets")
    @patch.object(p.subprocess, "run")
    def test_kafka_non_empty(self, run, offsets, exists, fingerprint):
        offsets.return_value = {"0": 100, "1": 50, "2": 20}

        with self.assertRaisesRegex(RuntimeError, "historical offsets"):
            p.initialize_ingestion_registry()

        run.assert_not_called()

    @patch.object(p, "source_csv_fingerprint", return_value="test_hash")
    @patch.object(p, "hdfs_exists")
    @patch.object(p, "get_kafka_offsets")
    @patch.object(p.subprocess, "check_output")
    @patch.object(p.subprocess, "run")
    def test_existing_bronze(
        self, run, output, offsets, exists, fingerprint
    ):
        offsets.return_value = self.zero_offsets

        exists.side_effect = lambda path: (
            path == "/bronze/evenements_web"
        )

        output.return_value = (
            "/bronze/evenements_web/date=2026-12-11"
        )

        with self.assertRaisesRegex(RuntimeError, "Existing data"):
            p.initialize_ingestion_registry()

        run.assert_not_called()

    @patch.object(p, "source_csv_fingerprint", return_value="test_hash")
    @patch.object(p, "hdfs_exists")
    @patch.object(p, "get_kafka_offsets")
    @patch.object(p.subprocess, "check_output")
    @patch.object(p.subprocess, "run")
    def test_existing_batch_without_manifest(
        self, run, output, offsets, exists, fingerprint
    ):
        offsets.return_value = self.zero_offsets

        exists.side_effect = lambda path: (
            path == "/airflow_metadata/ingestion/batches"
        )

        output.return_value = "batch_0_20000.json"

        with self.assertRaisesRegex(RuntimeError, "Existing data"):
            p.initialize_ingestion_registry()

        run.assert_not_called()


if __name__ == "__main__":
    unittest.main(verbosity=2)
