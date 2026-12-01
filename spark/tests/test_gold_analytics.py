"""Tests unitaires pour la couche Gold Analytics (sessions et cohort_metrics)."""
import unittest
from datetime import datetime, date

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    DoubleType,
    TimestampType,
    DateType,
)

import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "jobs"))

from gold_analytics_hudi import build_sessions_df, build_cohorts_df

SILVER_SCHEMA = StructType([
    StructField("event_time", TimestampType(), True),
    StructField("event_type", StringType(), True),
    StructField("product_id", LongType(), True),
    StructField("category_id", StringType(), True),
    StructField("category_code", StringType(), True),
    StructField("brand", StringType(), True),
    StructField("price", DoubleType(), True),
    StructField("user_id", LongType(), True),
    StructField("user_session", StringType(), True),
    StructField("kafka_topic", StringType(), True),
    StructField("kafka_partition", LongType(), True),
    StructField("kafka_offset", LongType(), True),
    StructField("event_date", DateType(), True),
])


def make_event(
    ts_str,
    event_type,
    user_id=10,
    user_session="s1",
    product_id=100,
    price=50.0,
):
    dt = datetime.fromisoformat(ts_str.replace("Z", "+00:00"))
    return (
        dt,
        event_type,
        product_id,
        "cat1",
        "electronics",
        "brandX",
        price,
        user_id,
        user_session,
        "evenements_web",
        0,
        1,
        dt.date(),
    )


class TestGoldAnalytics(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder
            .master("local[2]")
            .appName("TestGoldAnalytics")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "2")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def _df(self, rows):
        return self.spark.createDataFrame(rows, schema=SILVER_SCHEMA)

    def test_session_multi_events_duration_positive(self):
        """1. Une session avec plusieurs événements et une durée positive."""
        rows = [
            make_event("2026-11-22T10:00:00Z", "view", user_id=1, user_session="s1"),
            make_event("2026-11-22T10:05:00Z", "cart", user_id=1, user_session="s1"),
            make_event("2026-11-22T10:10:00Z", "purchase", user_id=1, user_session="s1", price=120.0),
        ]
        df = build_sessions_df(self._df(rows)).collect()
        self.assertEqual(len(df), 1)
        r = df[0]
        self.assertEqual(r["session_key"], "1_s1")
        self.assertEqual(r["duration_seconds"], 600)
        self.assertEqual(r["total_events"], 3)
        self.assertEqual(r["total_views"], 1)
        self.assertEqual(r["total_carts"], 1)
        self.assertEqual(r["total_purchases"], 1)
        self.assertTrue(r["is_converted"])
        self.assertFalse(r["is_bounce"])
        self.assertEqual(r["purchase_value"], 120.0)

    def test_session_multi_events_same_timestamp(self):
        """2. Une session avec plusieurs événements au même timestamp (durée 0 mais pas rebond)."""
        rows = [
            make_event("2026-11-22T10:00:00Z", "view", user_id=1, user_session="s2"),
            make_event("2026-11-22T10:00:00Z", "cart", user_id=1, user_session="s2"),
        ]
        df = build_sessions_df(self._df(rows)).collect()
        self.assertEqual(len(df), 1)
        r = df[0]
        self.assertEqual(r["duration_seconds"], 0)
        self.assertEqual(r["total_events"], 2)
        # Règle stricte validée : is_bounce = (total_events == 1)
        self.assertFalse(r["is_bounce"])

    def test_session_single_event_is_bounce(self):
        """3. Une session avec un seul événement (rebond avéré)."""
        rows = [
            make_event("2026-11-22T10:00:00Z", "view", user_id=1, user_session="s3"),
        ]
        df = build_sessions_df(self._df(rows)).collect()
        self.assertEqual(len(df), 1)
        r = df[0]
        self.assertEqual(r["total_events"], 1)
        self.assertEqual(r["duration_seconds"], 0)
        self.assertTrue(r["is_bounce"])
        self.assertFalse(r["is_converted"])

    def test_same_cookie_multiple_users(self):
        """4. Un même user_session associé à deux user_id différents."""
        rows = [
            make_event("2026-11-22T10:00:00Z", "view", user_id=100, user_session="shared_cookie"),
            make_event("2026-11-22T10:05:00Z", "view", user_id=200, user_session="shared_cookie"),
        ]
        df = build_sessions_df(self._df(rows)).collect()
        self.assertEqual(len(df), 2)
        keys = {r["session_key"] for r in df}
        self.assertEqual(keys, {"100_shared_cookie", "200_shared_cookie"})

    def test_anonymous_user_in_sessions(self):
        """5. Une session avec user_id = NULL (clé technique anonymous_<session>)."""
        rows = [
            make_event("2026-11-22T10:00:00Z", "view", user_id=None, user_session="anon_session"),
        ]
        df = build_sessions_df(self._df(rows)).collect()
        self.assertEqual(len(df), 1)
        r = df[0]
        self.assertEqual(r["session_key"], "anonymous_anon_session")
        self.assertIsNone(r["user_id"])
        self.assertTrue(r["is_bounce"])

    def test_user_active_multiple_dates_cohorts(self):
        """6. Un utilisateur actif sur plusieurs dates (rétention J0 et J+2)."""
        rows = [
            make_event("2026-11-20T08:00:00Z", "view", user_id=1),  # J0
            make_event("2026-11-22T12:00:00Z", "view", user_id=1),  # J+2
            make_event("2026-11-20T09:00:00Z", "view", user_id=2),  # user 2 J0 uniquement
        ]
        df = build_cohorts_df(self._df(rows)).collect()
        
        # Cohorte 2026-11-20 a 2 users (1 et 2)
        # J0 (2026-11-20) : active_users = 2, retention = 100.0%
        # J2 (2026-11-22) : active_users = 1 (user 1), retention = 50.0%
        j0 = [r for r in df if r["cohort_date"] == date(2026, 11, 20) and r["event_date"] == date(2026, 11, 20)][0]
        j2 = [r for r in df if r["cohort_date"] == date(2026, 11, 20) and r["event_date"] == date(2026, 11, 22)][0]
        
        self.assertEqual(j0["cohort_size"], 2)
        self.assertEqual(j0["active_users"], 2)
        self.assertEqual(j0["day_number"], 0)
        self.assertAlmostEqual(j0["retention_rate"], 100.0)

        self.assertEqual(j2["cohort_size"], 2)
        self.assertEqual(j2["active_users"], 1)
        self.assertEqual(j2["day_number"], 2)
        self.assertAlmostEqual(j2["retention_rate"], 50.0)

    def test_anonymous_user_excluded_from_cohorts(self):
        """7. Les utilisateurs anonymes (user_id IS NULL) sont exclus des cohortes."""
        rows = [
            make_event("2026-11-22T10:00:00Z", "view", user_id=None, user_session="anon1"),
            make_event("2026-11-22T11:00:00Z", "view", user_id=5, user_session="auth1"),
        ]
        df = build_cohorts_df(self._df(rows)).collect()
        self.assertEqual(len(df), 1)
        r = df[0]
        self.assertEqual(r["cohort_size"], 1)
        self.assertEqual(r["active_users"], 1)


if __name__ == "__main__":
    unittest.main(verbosity=2)
