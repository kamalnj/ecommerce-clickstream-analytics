"""Tests unitaires pour ml_purchase_prediction.py.

Vérifie :
1. Extraction correcte des exemples (1er événement non-achat).
2. Exclusion des sessions commençant directement par un achat.
3. Calcul exact du label (achat après rn=1).
4. Absence de features du futur (pas de data leakage).
5. Séparation train/test déterministe avec zéro fuite utilisateur.
6. Entraînement complet du pipeline et cohérence des métriques.
"""
import sys
import unittest
from datetime import datetime
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    DoubleType,
    TimestampType,
    DateType,
)

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "jobs"))

from ml_purchase_prediction import (
    build_ml_examples,
    split_train_test_by_user,
    train_logistic_regression,
)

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


def make_event(ts_second, event_type, user_id=1, user_session="s1", offset=0, price=20.0):
    dt = datetime(2026, 11, 22, 10, 0, ts_second)
    return (
        dt,
        event_type,
        1001,
        "cat1",
        "appliances.kitchen",
        "samsung",
        price,
        user_id,
        user_session,
        "evenements_web",
        0,
        offset,
        dt.date(),
    )


class TestMLPurchasePrediction(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("TestMLPurchasePrediction")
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

    def test_first_event_view_then_purchase_is_positive(self):
        """Une session view -> cart -> purchase donne label=1.0 et is_cart=0.0."""
        rows = [
            make_event(1, "view", user_id=1, user_session="s_pos", offset=1),
            make_event(2, "cart", user_id=1, user_session="s_pos", offset=2),
            make_event(3, "purchase", user_id=1, user_session="s_pos", offset=3),
        ]
        examples = build_ml_examples(self._df(rows)).collect()
        self.assertEqual(len(examples), 1)
        ex = examples[0]
        self.assertEqual(ex["label"], 1.0)
        self.assertEqual(ex["is_cart"], 0.0)
        self.assertEqual(ex["hour"], 10.0)
        self.assertEqual(ex["known_category"], 1.0)
        self.assertEqual(ex["known_brand"], 1.0)

    def test_first_event_purchase_is_excluded(self):
        """Une session dont le premier événement est un achat est exclue."""
        rows = [
            make_event(1, "purchase", user_id=2, user_session="s_direct_buy", offset=1),
            make_event(2, "view", user_id=2, user_session="s_direct_buy", offset=2),
        ]
        examples = build_ml_examples(self._df(rows)).collect()
        self.assertEqual(len(examples), 0)

    def test_session_no_purchase_is_negative(self):
        """Une session view -> view sans purchase donne label=0.0."""
        rows = [
            make_event(1, "view", user_id=3, user_session="s_neg", offset=1),
            make_event(2, "view", user_id=3, user_session="s_neg", offset=2),
        ]
        examples = build_ml_examples(self._df(rows)).collect()
        self.assertEqual(len(examples), 1)
        self.assertEqual(examples[0]["label"], 0.0)

    def test_no_future_features_leakage(self):
        """Vérifie qu'aucune métrique finale (total_purchases, duration, etc.) n'est exposée."""
        rows = [
            make_event(1, "view", user_id=4, user_session="s_leak", offset=1),
            make_event(2, "purchase", user_id=4, user_session="s_leak", offset=2),
        ]
        cols = build_ml_examples(self._df(rows)).columns
        forbidden = ["total_events", "duration_seconds", "total_purchases", "total_carts", "is_converted"]
        for col in forbidden:
            self.assertNotIn(col, cols)

    def test_user_split_zero_data_leakage(self):
        """La séparation train/test est strictement disjointe au niveau des utilisateurs."""
        rows = [
            make_event(1, "view", user_id=u, user_session=f"s_{u}", offset=u)
            for u in range(1, 21)
        ]
        df = build_ml_examples(self._df(rows))
        train, test = split_train_test_by_user(df, train_ratio=0.8)
        
        train_users = train.select("user_id")
        test_users = test.select("user_id")
        intersection = train_users.intersect(test_users).count()
        self.assertEqual(intersection, 0)

    def test_pipeline_train_and_metrics_consistency(self):
        """Entraîne le modèle sur un jeu minimal synthétique et vérifie les métriques."""
        rows = []
        # Utilisateurs d'apprentissage et de test avec classes 0 et 1
        for u in range(1, 30):
            # Positifs
            rows.append(make_event(1, "view", user_id=u, user_session=f"s_{u}_1", offset=1))
            rows.append(make_event(2, "purchase", user_id=u, user_session=f"s_{u}_1", offset=2))
            # Négatifs
            rows.append(make_event(1, "view", user_id=u, user_session=f"s_{u}_2", offset=3))
            rows.append(make_event(2, "view", user_id=u, user_session=f"s_{u}_2", offset=4))

        examples = build_ml_examples(self._df(rows)).cache()
        train, test = split_train_test_by_user(examples, train_ratio=0.8)
        model, metrics_df, preds = train_logistic_regression(train, test, model_version="test-v1")
        
        m = metrics_df.first().asDict()
        self.assertEqual(m["tp"] + m["tn"] + m["fp"] + m["fn"], m["test_size"])
        self.assertGreaterEqual(m["roc_auc"], 0.0)
        self.assertLessEqual(m["roc_auc"], 1.0)
        self.assertIn("probability", preds.columns)


if __name__ == "__main__":
    unittest.main(verbosity=2)
