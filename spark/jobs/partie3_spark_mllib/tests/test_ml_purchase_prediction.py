"""Tests unitaires pour ml_purchase_prediction.py (modèle final cfg10 + brand).

Vérifie :
1. Extraction correcte des exemples (1er événement non-achat, catégories, marque, encodage cyclique).
2. Exclusion des sessions commençant directement par un achat.
3. Anti-data-leakage strict (session courante, session chevauchée et session future exclues).
4. Calcul exact de la récence et des ratios historiques sur session antérieure terminée.
5. Sélection Top-N marques exclusivement sur Train ('unknown' / 'other').
6. Séparation train/test déterministe avec zéro fuite utilisateur.
7. Entraînement complet du pipeline (cfg10 + brand, seuil 0.075) et cohérence des métriques.
"""
import math
import sys
import unittest
from datetime import datetime
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DateType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from partie3_spark_mllib.ml_purchase_prediction import (
    NUMERIC_FEATURES,
    build_ml_examples,
    fit_top_n_brands_on_train,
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


def make_event(
    ts_second_or_dt,
    event_type,
    user_id=1,
    user_session="s1",
    offset=0,
    price=20.0,
    category_code="appliances.kitchen",
    brand="samsung",
):
    if isinstance(ts_second_or_dt, datetime):
        dt = ts_second_or_dt
    else:
        dt = datetime(2026, 11, 22, 6, 0, ts_second_or_dt)
    return (
        dt,
        event_type,
        1001,
        "cat1",
        category_code,
        brand,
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
            .appName("TestMLPurchasePredictionFinal")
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

    def test_01_first_event_view_then_purchase_and_encodings(self):
        """Session view -> cart -> purchase : label=1.0, log1p(price), cat_l1/l2, brand, cyclique."""
        rows = [
            make_event(1, "view", user_id=1, user_session="s_pos", offset=1, price=99.0, brand="  Apple "),
            make_event(2, "cart", user_id=1, user_session="s_pos", offset=2),
            make_event(3, "purchase", user_id=1, user_session="s_pos", offset=3),
        ]
        examples = build_ml_examples(self._df(rows)).collect()
        self.assertEqual(len(examples), 1)
        ex = examples[0]
        self.assertEqual(ex["label"], 1.0)
        self.assertEqual(ex["is_cart"], 0.0)
        self.assertAlmostEqual(ex["price"], math.log1p(99.0), places=5)
        self.assertEqual(ex["cat_l1"], "appliances")
        self.assertEqual(ex["cat_l2"], "kitchen")
        self.assertEqual(ex["brand_clean"], "apple")
        # 6h00 UTC -> sin(pi/2)=1.0, cos(pi/2)=0.0
        self.assertAlmostEqual(ex["hour_sin"], 1.0, places=4)
        self.assertAlmostEqual(ex["hour_cos"], 0.0, places=4)
        # Session courante exclue de son propre historique
        self.assertEqual(ex["is_returning_user"], 0.0)
        self.assertEqual(ex["user_past_events"], 0.0)
        self.assertEqual(ex["log_seconds_since_last_event"], 0.0)

    def test_02_session_starting_with_purchase_is_excluded(self):
        """Une session commençant par purchase est exclue des exemples."""
        rows = [
            make_event(1, "purchase", user_id=2, user_session="s_direct", offset=1),
            make_event(2, "view", user_id=2, user_session="s_direct", offset=2),
        ]
        self.assertEqual(build_ml_examples(self._df(rows)).count(), 0)

    def test_03_anti_leakage_prior_overlap_and_future_sessions(self):
        """Seules les sessions passées terminées avant T0 alimentent l'historique."""
        rows = [
            # Session passée terminée (08:00 -> 08:10) : 4 events (1 view, 2 carts, 1 purchase)
            make_event(datetime(2026, 11, 22, 8, 0, 0), "view", user_id=3, user_session="s_done", offset=1),
            make_event(datetime(2026, 11, 22, 8, 3, 0), "cart", user_id=3, user_session="s_done", offset=2),
            make_event(datetime(2026, 11, 22, 8, 6, 0), "cart", user_id=3, user_session="s_done", offset=3),
            make_event(datetime(2026, 11, 22, 8, 10, 0), "purchase", user_id=3, user_session="s_done", offset=4),
            # Session chevauchée (09:50 -> 10:30) : non terminée à T0=10:00 -> DOIT ÊTRE EXCLUE
            make_event(datetime(2026, 11, 22, 9, 50, 0), "view", user_id=3, user_session="s_overlap", offset=5),
            make_event(datetime(2026, 11, 22, 10, 30, 0), "purchase", user_id=3, user_session="s_overlap", offset=8),
            # Session courante (T0 = 10:00 -> delta depuis s_done = 6600s)
            make_event(datetime(2026, 11, 22, 10, 0, 0), "view", user_id=3, user_session="s_curr", offset=6),
            # Session future (12:00) -> DOIT ÊTRE EXCLUE
            make_event(datetime(2026, 11, 22, 12, 0, 0), "purchase", user_id=3, user_session="s_future", offset=9),
        ]
        res = build_ml_examples(self._df(rows)).filter("user_session = 's_curr'").collect()
        self.assertEqual(len(res), 1)
        r = res[0]
        self.assertEqual(r["is_returning_user"], 1.0)
        self.assertAlmostEqual(r["user_past_purchase_rate"], 0.25, places=5)
        self.assertAlmostEqual(r["user_past_cart_rate"], 0.50, places=5)
        self.assertAlmostEqual(r["user_past_events"], math.log1p(4.0), places=5)
        self.assertAlmostEqual(r["log_seconds_since_last_event"], math.log1p(6600.0), places=4)

    def test_04_top_n_brands_only_from_train(self):
        """Top-N marques est ajusté uniquement sur Train ('unknown' et 'other' gérés)."""
        train_rows = [
            make_event(1, "view", user_id=10, user_session="t1", offset=1, brand="samsung"),
            make_event(2, "view", user_id=11, user_session="t2", offset=2, brand="samsung"),
            make_event(3, "view", user_id=12, user_session="t3", offset=3, brand="apple"),
            make_event(4, "view", user_id=13, user_session="t4", offset=4, brand=None),
        ]
        test_rows = [
            make_event(5, "view", user_id=14, user_session="te1", offset=5, brand="xiaomi"),
            make_event(6, "view", user_id=15, user_session="te2", offset=6, brand="apple"),
            make_event(7, "view", user_id=16, user_session="te3", offset=7, brand=None),
        ]
        tr_ex = build_ml_examples(self._df(train_rows))
        te_ex = build_ml_examples(self._df(test_rows))

        _, te_mapped, top_brands = fit_top_n_brands_on_train(tr_ex, te_ex, top_n=1)
        self.assertEqual(top_brands, ["samsung"])
        te_map = {r["user_session"]: r["brand_grouped"] for r in te_mapped.collect()}
        self.assertEqual(te_map["te1"], "other")
        self.assertEqual(te_map["te2"], "other")
        self.assertEqual(te_map["te3"], "unknown")

    def test_05_user_split_zero_overlap(self):
        """Aucun user_id ne doit se retrouver à la fois dans train et test."""
        rows = [
            make_event(1, "view", user_id=u, user_session=f"s_{u}", offset=u)
            for u in range(1, 51)
        ]
        examples = build_ml_examples(self._df(rows))
        train_df, test_df = split_train_test_by_user(examples, train_ratio=0.8)

        train_users = {r["user_id"] for r in train_df.select("user_id").collect()}
        test_users = {r["user_id"] for r in test_df.select("user_id").collect()}
        self.assertEqual(len(train_users & test_users), 0)
        self.assertGreater(len(train_users), 0)
        self.assertGreater(len(test_users), 0)

    def test_06_train_logistic_regression_end_to_end(self):
        """Entraînement complet du Pipeline (cfg10 + brand) et cohérence des métriques."""
        rows = []
        for u in range(1, 41):
            cat = "electronics.smartphone" if u % 2 == 0 else "appliances.kitchen"
            b = ["samsung", "apple", "xiaomi", None][u % 4]
            rows.append(
                make_event(
                    1, "view", user_id=u, user_session=f"s_{u}", offset=u,
                    price=15.0 * u, category_code=cat, brand=b,
                )
            )
            if u % 2 == 0:
                rows.append(
                    make_event(
                        2, "purchase", user_id=u, user_session=f"s_{u}", offset=u + 100,
                        category_code=cat, brand=b,
                    )
                )

        examples = build_ml_examples(self._df(rows))
        train_df, test_df = split_train_test_by_user(examples, train_ratio=0.8)

        model, metrics_df, preds_df = train_logistic_regression(
            train_df, test_df, model_version="v3.0-test", input_path="test_input", threshold=0.075, top_n_brands=2
        )
        self.assertIsNotNone(model)
        m = metrics_df.collect()[0]
        self.assertEqual(m["model_version"], "v3.0-test")
        self.assertEqual(m["threshold"], 0.075)
        self.assertGreater(m["num_features"], len(NUMERIC_FEATURES))
        self.assertEqual(m["tp"] + m["tn"] + m["fp"] + m["fn"], m["test_size"])
        self.assertEqual(preds_df.count(), m["test_size"])


if __name__ == "__main__":
    unittest.main()
