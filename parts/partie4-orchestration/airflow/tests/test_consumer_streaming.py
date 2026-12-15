import sys
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(
    0,
    str(Path(__file__).resolve().parents[1] / "scripts")
)

import pipeline_utils as p


OFFSETS_FILE = "\n".join([
    "v1",
    json.dumps({"batchWatermarkMs": 0, "batchTimestampMs": 1, "conf": {}}),
    json.dumps({"evenements_web": {"2": 30, "1": 20, "0": 10}}),
])


class TestCheckpointOffsets(unittest.TestCase):

    def test_parse_checkpoint_offsets(self):
        self.assertEqual(
            p.parse_checkpoint_offsets(OFFSETS_FILE),
            {"0": 10, "1": 20, "2": 30}
        )

    def test_parse_checkpoint_without_topic(self):
        content = "v1\n{}\n" + json.dumps({"other": {"0": 1}})

        with self.assertRaises(RuntimeError):
            p.parse_checkpoint_offsets(content)

    def test_lag_with_missing_partition(self):
        self.assertEqual(
            p.compute_consumer_lag(
                {"0": 10, "1": 20, "2": 30},
                {"0": 10, "1": 15}
            ),
            {"0": 0, "1": 5, "2": 30}
        )

    @patch.object(p, "hdfs_exists", return_value=True)
    @patch.object(p.subprocess, "check_output")
    def test_latest_batch_ignores_crc_files(self, check_output, exists):
        check_output.return_value = "\n".join([
            "Found 4 items",
            "-rw-r--r-- 1 hadoop supergroup 29 2026-12-15 10:00 /c/commits/.9.crc",
            "-rw-r--r-- 1 hadoop supergroup 29 2026-12-15 10:00 /c/commits/9",
            "-rw-r--r-- 1 hadoop supergroup 29 2026-12-15 10:01 /c/commits/10",
            "-rw-r--r-- 1 hadoop supergroup 29 2026-12-15 10:01 /c/commits/.10.crc",
        ])

        self.assertEqual(p.latest_checkpoint_batch("/c/commits"), 10)

    @patch.object(p, "hdfs_exists", return_value=False)
    def test_no_checkpoint_means_nothing_consumed(self, exists):
        self.assertEqual(p.get_consumer_committed_offsets(), {})

    @patch.object(p, "latest_checkpoint_batch", return_value=7)
    @patch.object(p.subprocess, "check_output", return_value=OFFSETS_FILE)
    def test_committed_offsets_read_from_last_commit(self, check_output, batch):
        self.assertEqual(
            p.get_consumer_committed_offsets(),
            {"0": 10, "1": 20, "2": 30}
        )

        command = check_output.call_args[0][0]
        self.assertEqual(command[-1], p.CONSUMER_CHECKPOINT + "/offsets/7")


class TestWaitKafkaLag(unittest.TestCase):

    @patch.object(p, "get_consumer_committed_offsets")
    @patch.object(p, "get_kafka_offsets")
    def test_returns_when_lag_is_zero(self, end, committed):
        end.return_value = {"0": 10, "1": 20, "2": 30}
        committed.return_value = {"0": 10, "1": 20, "2": 30}

        p.wait_kafka_lag(timeout=5)

    @patch.object(p, "get_consumer_committed_offsets", return_value={})
    @patch.object(p, "get_kafka_offsets")
    def test_empty_topic_without_checkpoint(self, end, committed):
        end.return_value = {"0": 0, "1": 0, "2": 0}

        p.wait_kafka_lag(timeout=5)

    @patch("time.sleep")
    @patch.object(p, "get_consumer_committed_offsets")
    @patch.object(p, "get_kafka_offsets")
    def test_waits_until_consumer_catches_up(self, end, committed, sleep):
        end.return_value = {"0": 10, "1": 20, "2": 30}
        committed.side_effect = [
            {"0": 5, "1": 20, "2": 30},
            {"0": 10, "1": 20, "2": 30},
        ]

        p.wait_kafka_lag(timeout=60)

        self.assertEqual(committed.call_count, 2)
        sleep.assert_called_once()

    @patch.object(p, "get_consumer_committed_offsets")
    @patch.object(p, "get_kafka_offsets")
    def test_checkpoint_ahead_of_kafka(self, end, committed):
        end.return_value = {"0": 0, "1": 0, "2": 0}
        committed.return_value = {"0": 10, "1": 0, "2": 0}

        with self.assertRaises(RuntimeError):
            p.wait_kafka_lag(timeout=5)

    @patch.object(p, "get_consumer_committed_offsets")
    @patch.object(p, "get_kafka_offsets")
    def test_negative_lag_is_not_cancelled_by_positive_lag(self, end, committed):
        end.return_value = {"0": 0, "1": 10}
        committed.return_value = {"0": 10, "1": 0}

        with self.assertRaises(RuntimeError):
            p.wait_kafka_lag(timeout=5)


class TestConsumerContainer(unittest.TestCase):

    def test_command_uses_airflow_volumes(self):
        command = p.consumer_command()

        self.assertEqual(command[:2], ["docker", "run"])
        self.assertIn("--volumes-from", command)
        self.assertIn(
            p.PROJECT_NAME + "-airflow-scheduler-1:ro", command
        )
        self.assertIn(
            "/project/parts/partie2-ingestion/jobs/kafka_to_bronze_streaming.py",
            command
        )
        self.assertNotIn("compose", command)

        checkpoint = command[command.index("--checkpoint-path") + 1]
        self.assertTrue(checkpoint.endswith(p.CONSUMER_CHECKPOINT))

    @patch.object(p, "run_command")
    @patch.object(p, "stop_consumer")
    @patch.object(p, "consumer_exists", return_value=True)
    def test_start_stops_existing_consumer(self, exists, stop, run):
        p.start_consumer()

        stop.assert_called_once()
        run.assert_called_once_with(p.consumer_command())

    @patch.object(p, "run_command")
    @patch.object(p, "consumer_exists", return_value=False)
    def test_stop_when_not_running(self, exists, run):
        p.stop_consumer()

        run.assert_not_called()


class TestNotifyFailure(unittest.TestCase):

    def test_failure_is_logged(self):
        class TaskInstance:
            dag_id = "clickstream_pipeline"
            task_id = "spark_silver"
            try_number = 1
            log_url = "http://localhost:8081/log"

        with tempfile.TemporaryDirectory() as directory:
            log_file = Path(directory) / "failures.jsonl"

            with patch.object(p, "FAILURE_LOG", str(log_file)):
                p.notify_failure({
                    "task_instance": TaskInstance(),
                    "exception": RuntimeError("boom"),
                    "run_id": "scheduled__2026-12-15",
                    "params": {"process_date": "2026-12-14"},
                })

            record = json.loads(log_file.read_text(encoding="utf-8"))

        self.assertEqual(record["task_id"], "spark_silver")
        self.assertEqual(record["process_date"], "2026-12-14")
        self.assertIn("boom", record["error"])

    def test_unwritable_log_does_not_raise(self):
        with patch.object(p, "FAILURE_LOG", "/nonexistent/dir/f.jsonl"):
            p.notify_failure({"exception": RuntimeError("boom")})


if __name__ == "__main__":
    unittest.main()
