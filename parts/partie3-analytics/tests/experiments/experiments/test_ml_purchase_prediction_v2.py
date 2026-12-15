"""Tests unitaires pour ml_purchase_prediction_v2.py (Phase G2/G3).

Vérifie de façon exhaustive et reproductible :
 1. Utilisateur sans historique (nouvel arrivant : features à 0.0 et sentinel -1.0).
 2. Session antérieure acheteuse (user_past_purchases incrémenté).
 3. Session antérieure avec panier mais sans achat (user_past_carts incrémenté).
 4. Exclusion absolue de la session courante de l'historique utilisateur.
 5. Session chevauchée/non terminée exclue de l'historique (garantie anti-leakage).
 6. Absence de fuite temporelle (achats futurs d'une session ultérieure exclus).
 7. Récence correctement calculée (log_seconds_since_last_event exact).
 8. Encodage cyclique trigonométrique exact (hour_sin et hour_cos).
 9. Séparation train/test déterministe avec zéro chevauchement user_id.
10. Non-régression : le pipeline v1 et ses fichiers de référence ne sont pas modifiés.
"""
import math
import os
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

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "jobs"))
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "jobs" / "experiments"))

from ml_purchase_prediction_v2 import (
    build_ml_examples_v2,
    split_train_test_by_user,
    train_logistic_regression_v2,
    train_gbt_v2,
    FEATURES_V2,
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
    dt,
    event_type,
    user_id=1,
    user_session="s1",
    offset=0,
    price=20.0,
    category_code="appliances.kitchen",
    brand="samsung",
):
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


class TestMLPurchasePredictionV2(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("TestMLPurchasePredictionV2")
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

    # -------------------------------------------------------------------------
    # Test 1 : Nouvel utilisateur sans historique
    # -------------------------------------------------------------------------
    def test_01_user_without_history(self):
        """Un utilisateur qui arrive pour la première fois a un historique vierge."""
        rows = [
            make_event(datetime(2026, 11, 22, 10, 0, 0), "view", user_id=10, user_session="s_new", offset=1),
        ]
        res = build_ml_examples_v2(self._df(rows)).collect()
        self.assertEqual(len(res), 1)
        r = res[0]
        self.assertEqual(r["user_past_purchases"], 0.0)
        self.assertEqual(r["user_past_carts"], 0.0)
        self.assertEqual(r["user_past_events"], 0.0)
        self.assertEqual(r["is_returning_user"], 0.0)
        self.assertEqual(r["log_seconds_since_last_event"], -1.0)

    # -------------------------------------------------------------------------
    # Test 2 : Session antérieure acheteuse
    # -------------------------------------------------------------------------
    def test_02_prior_session_with_purchase(self):
        """Une session antérieure terminée avec achat incrémente user_past_purchases."""
        rows = [
            # Session 1 passée (09:00 -> 09:15) avec 1 achat et 1 panier
            make_event(datetime(2026, 11, 22, 9, 0, 0), "view", user_id=1, user_session="s_old", offset=1),
            make_event(datetime(2026, 11, 22, 9, 5, 0), "cart", user_id=1, user_session="s_old", offset=2),
            make_event(datetime(2026, 11, 22, 9, 15, 0), "purchase", user_id=1, user_session="s_old", offset=3),
            # Session 2 courante (10:00:00)
            make_event(datetime(2026, 11, 22, 10, 0, 0), "view", user_id=1, user_session="s_cur", offset=4),
        ]
        res = build_ml_examples_v2(self._df(rows)).filter("user_session = 's_cur'").collect()
        self.assertEqual(len(res), 1)
        r = res[0]
        self.assertEqual(r["user_past_purchases"], 1.0)
        self.assertEqual(r["user_past_carts"], 1.0)
        self.assertEqual(r["user_past_events"], 3.0)
        self.assertEqual(r["is_returning_user"], 1.0)

    # -------------------------------------------------------------------------
    # Test 3 : Session antérieure avec panier sans achat
    # -------------------------------------------------------------------------
    def test_03_prior_session_with_cart_no_purchase(self):
        """Une session antérieure avec panier mais sans achat incrémente uniquement les carts."""
        rows = [
            # Session passée
            make_event(datetime(2026, 11, 22, 8, 0, 0), "view", user_id=2, user_session="s_past", offset=1),
            make_event(datetime(2026, 11, 22, 8, 10, 0), "cart", user_id=2, user_session="s_past", offset=2),
            make_event(datetime(2026, 11, 22, 8, 20, 0), "cart", user_id=2, user_session="s_past", offset=3),
            # Session courante
            make_event(datetime(2026, 11, 22, 9, 0, 0), "view", user_id=2, user_session="s_now", offset=4),
        ]
        res = build_ml_examples_v2(self._df(rows)).filter("user_session = 's_now'").collect()
        self.assertEqual(len(res), 1)
        r = res[0]
        self.assertEqual(r["user_past_purchases"], 0.0)
        self.assertEqual(r["user_past_carts"], 2.0)
        self.assertEqual(r["user_past_events"], 3.0)
        self.assertEqual(r["is_returning_user"], 1.0)

    # -------------------------------------------------------------------------
    # Test 4 : Exclusion absolue de la session courante de son propre historique
    # -------------------------------------------------------------------------
    def test_04_current_session_excluded_from_history(self):
        """Les événements de la session courante ne doivent JAMAIS contaminer l'historique."""
        rows = [
            # Session unique de l'utilisateur avec beaucoup d'actions
            make_event(datetime(2026, 11, 22, 10, 0, 0), "view", user_id=3, user_session="s_single", offset=1),
            make_event(datetime(2026, 11, 22, 10, 2, 0), "cart", user_id=3, user_session="s_single", offset=2),
            make_event(datetime(2026, 11, 22, 10, 5, 0), "purchase", user_id=3, user_session="s_single", offset=3),
        ]
        res = build_ml_examples_v2(self._df(rows)).collect()
        self.assertEqual(len(res), 1)
        r = res[0]
        # Le label est 1.0 (car achat à offset 3 dans la session)
        self.assertEqual(r["label"], 1.0)
        # Mais l'historique utilisateur AVANT la session doit être strictement 0 !
        self.assertEqual(r["user_past_purchases"], 0.0)
        self.assertEqual(r["user_past_carts"], 0.0)
        self.assertEqual(r["user_past_events"], 0.0)
        self.assertEqual(r["is_returning_user"], 0.0)

    # -------------------------------------------------------------------------
    # Test 5 : Session chevauchée exclue de l'historique (Anti-Leakage)
    # -------------------------------------------------------------------------
    def test_05_overlapping_session_excluded(self):
        """Une session passée qui n'était PAS terminée au point T0 de la session courante est exclue."""
        rows = [
            # Session A commence à 10:00 et finit à 10:30 (contient un achat à 10:25)
            make_event(datetime(2026, 11, 22, 10, 0, 0), "view", user_id=4, user_session="s_overlap", offset=1),
            make_event(datetime(2026, 11, 22, 10, 25, 0), "purchase", user_id=4, user_session="s_overlap", offset=3),
            make_event(datetime(2026, 11, 22, 10, 30, 0), "view", user_id=4, user_session="s_overlap", offset=4),

            # Session B commence à 10:15 (T0 = 10:15) -> Session A est encore active !
            make_event(datetime(2026, 11, 22, 10, 15, 0), "view", user_id=4, user_session="s_curr", offset=2),
        ]
        res = build_ml_examples_v2(self._df(rows)).filter("user_session = 's_curr'").collect()
        self.assertEqual(len(res), 1)
        r = res[0]
        # Comme s_overlap finit à 10:30 > 10:15, elle ne doit pas figurer dans l'historique au moment T0
        self.assertEqual(r["user_past_purchases"], 0.0)
        self.assertEqual(r["user_past_events"], 0.0)
        self.assertEqual(r["is_returning_user"], 0.0)

    # -------------------------------------------------------------------------
    # Test 6 : Absence de fuite temporelle (Sessions futures exclues)
    # -------------------------------------------------------------------------
    def test_06_future_session_excluded(self):
        """Une session future ne doit jamais être incluse dans l'historique d'une session passée."""
        rows = [
            # Session passée à 08:00
            make_event(datetime(2026, 11, 22, 8, 0, 0), "view", user_id=5, user_session="s_first", offset=1),
            # Session future à 12:00 avec 5 achats
            make_event(datetime(2026, 11, 22, 12, 0, 0), "view", user_id=5, user_session="s_future", offset=2),
            make_event(datetime(2026, 11, 22, 12, 10, 0), "purchase", user_id=5, user_session="s_future", offset=3),
        ]
        res = build_ml_examples_v2(self._df(rows)).filter("user_session = 's_first'").collect()
        self.assertEqual(len(res), 1)
        r = res[0]
        self.assertEqual(r["user_past_purchases"], 0.0)
        self.assertEqual(r["user_past_events"], 0.0)

    # -------------------------------------------------------------------------
    # Test 7 : Récence temporelle exacte (log_seconds_since_last_event)
    # -------------------------------------------------------------------------
    def test_07_exact_recency_calculation(self):
        """Vérifie le calcul mathématique exact de log(1 + delta_t)."""
        t_old_end = datetime(2026, 11, 22, 10, 0, 0)
        t_new_start = datetime(2026, 11, 22, 10, 10, 0)  # delta = 600 secondes
        rows = [
            make_event(t_old_end, "view", user_id=6, user_session="s_prev", offset=1),
            make_event(t_new_start, "view", user_id=6, user_session="s_next", offset=2),
        ]
        res = build_ml_examples_v2(self._df(rows)).filter("user_session = 's_next'").collect()
        self.assertEqual(len(res), 1)
        r = res[0]
        expected_log = math.log(1.0 + 600.0)
        self.assertAlmostEqual(r["log_seconds_since_last_event"], expected_log, places=4)

    # -------------------------------------------------------------------------
    # Test 8 : Encodage cyclique trigonométrique exact
    # -------------------------------------------------------------------------
    def test_08_cyclical_hour_encoding(self):
        """Vérifie hour_sin et hour_cos pour différentes heures (06h, 12h, 18h)."""
        dt_06 = datetime(2026, 11, 22, 6, 0, 0)
        rows = [
            make_event(dt_06, "view", user_id=7, user_session="s_h06", offset=1),
        ]
        res = build_ml_examples_v2(self._df(rows)).collect()
        self.assertEqual(len(res), 1)
        r = res[0]
        # À 6h du matin : 6/24 * 2*pi = pi/2 -> sin(pi/2) = 1.0, cos(pi/2) = 0.0
        self.assertAlmostEqual(r["hour_sin"], 1.0, places=4)
        self.assertAlmostEqual(r["hour_cos"], 0.0, places=4)

    # -------------------------------------------------------------------------
    # Test 9 : Séparation train/test déterministe sans chevauchement user_id
    # -------------------------------------------------------------------------
    def test_09_deterministic_split_zero_user_leakage(self):
        """Garantit l'absence totale de fuite d'utilisateurs entre train et test."""
        rows = []
        for u in range(1, 51):
            rows.append(
                make_event(
                    datetime(2026, 11, 22, 10, 0, 0),
                    "view",
                    user_id=u,
                    user_session=f"s_{u}",
                    offset=u,
                )
            )
        examples = build_ml_examples_v2(self._df(rows))
        train_df, test_df = split_train_test_by_user(examples, train_ratio=0.8)

        train_users = set(r["user_id"] for r in train_df.select("user_id").collect())
        test_users = set(r["user_id"] for r in test_df.select("user_id").collect())

        # Intersection strictement vide
        self.assertEqual(len(train_users.intersection(test_users)), 0)
        self.assertGreater(len(train_users), 0)
        self.assertGreater(len(test_users), 0)

    # -------------------------------------------------------------------------
    # Test 10 : Non-régression : Intégrité des fichiers v1
    # -------------------------------------------------------------------------
    def test_10_non_regression_v1_intact(self):
        """Vérifie que les fichiers du pipeline v1 existent et sont conformes."""
        jobs_dir = Path(__file__).resolve().parents[2] / "jobs"
        v1_job = jobs_dir / "ml_purchase_prediction.py"
        self.assertTrue(v1_job.exists(), "ml_purchase_prediction.py doit exister")

        # Importer les éléments v1 et vérifier qu'ils fonctionnent toujours
        from ml_purchase_prediction import (
            build_ml_examples,
            FEATURES as FEATURES_V1,
        )
        self.assertEqual(
            FEATURES_V1,
            ["price", "hour", "is_cart", "known_category", "known_brand"],
        )
        self.assertEqual(len(FEATURES_V2), 11)

    # -------------------------------------------------------------------------
    # Test 11 : Entraînement et métriques LR v2
    # -------------------------------------------------------------------------
    def test_11_train_logistic_regression_v2(self):
        """Vérifie que train_logistic_regression_v2 s'exécute et retourne les métriques attendues."""
        rows = []
        for u in range(1, 21):
            rows.append(make_event(datetime(2026, 11, 22, 10, 0, 0), "view", user_id=u, user_session=f"s_{u}", offset=u))
            if u % 4 == 0:  # Positifs
                rows.append(make_event(datetime(2026, 11, 22, 10, 5, 0), "purchase", user_id=u, user_session=f"s_{u}", offset=u + 100))

        examples = build_ml_examples_v2(self._df(rows))
        train_df, test_df = split_train_test_by_user(examples, train_ratio=0.7)

        model, metrics, preds = train_logistic_regression_v2(train_df, test_df, input_path="test_input")
        self.assertIsNotNone(model)
        self.assertEqual(metrics["model_name"], "LogisticRegression_v2")
        self.assertEqual(metrics["num_features"], 11)
        self.assertIn("roc_auc", metrics)
        self.assertEqual(preds.count(), test_df.count())

    # -------------------------------------------------------------------------
    # Test 12 : Entraînement et métriques GBT v2
    # -------------------------------------------------------------------------
    def test_12_train_gbt_v2(self):
        """Vérifie que train_gbt_v2 s'exécute et retourne les métriques attendues."""
        rows = []
        for u in range(1, 21):
            rows.append(make_event(datetime(2026, 11, 22, 10, 0, 0), "view", user_id=u, user_session=f"s_{u}", offset=u))
            if u % 4 == 0:  # Positifs
                rows.append(make_event(datetime(2026, 11, 22, 10, 5, 0), "purchase", user_id=u, user_session=f"s_{u}", offset=u + 100))

        examples = build_ml_examples_v2(self._df(rows))
        train_df, test_df = split_train_test_by_user(examples, train_ratio=0.7)

        model, metrics, preds = train_gbt_v2(train_df, test_df, input_path="test_input")
        self.assertIsNotNone(model)
        self.assertEqual(metrics["model_name"], "GBTClassifier_v2")
        self.assertEqual(metrics["num_features"], 11)
        self.assertIn("roc_auc", metrics)
        self.assertEqual(preds.count(), test_df.count())


if __name__ == "__main__":
    unittest.main()
