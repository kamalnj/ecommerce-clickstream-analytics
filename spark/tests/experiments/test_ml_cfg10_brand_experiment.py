"""Tests unitaires pour ml_cfg10_brand_experiment.py (isolés)."""
import sys
import unittest
from datetime import datetime
from pathlib import Path

from pyspark.sql import SparkSession

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "jobs" / "experiments"))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from ml_cfg10_brand_experiment import (
    add_brand_column,
    fit_top_n_brands_on_train,
    run_cfg10_brand_comparison,
)
from ml_lr_v3_experiments import (
    add_h2_category_columns,
    add_h3b_history_ratios,
    apply_h1_numeric_transforms,
)
from ml_purchase_prediction_v2 import build_ml_examples_v2, split_train_test_by_user
from test_ml_purchase_prediction_v2 import SILVER_SCHEMA, make_event


class TestCfg10BrandExperiment(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("TestCfg10BrandExperiment")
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

    def test_01_add_brand_column_handles_null_empty_and_whitespace(self):
        """Vérifie la normalisation de brand ('unknown' si null/vide, trim/lower sinon)."""
        rows = [
            make_event(datetime(2026, 11, 22, 10, 0, 0), "view", user_id=1, user_session="s1", offset=1, brand="  Samsung "),
            make_event(datetime(2026, 11, 22, 10, 1, 0), "view", user_id=2, user_session="s2", offset=2, brand=None),
            make_event(datetime(2026, 11, 22, 10, 2, 0), "view", user_id=3, user_session="s3", offset=3, brand="   "),
        ]
        df = self._df(rows)
        ex = add_brand_column(build_ml_examples_v2(df), df)
        by_sess = {r["user_session"]: r["brand_clean"] for r in ex.collect()}

        self.assertEqual(by_sess["s1"], "samsung")
        self.assertEqual(by_sess["s2"], "unknown")
        self.assertEqual(by_sess["s3"], "unknown")

    def test_02_top_n_brands_fitted_only_on_train_no_leakage(self):
        """Le Top-N est extrait uniquement sur Train ; marques rares/inconnues -> 'other'."""
        train_rows = [
            make_event(datetime(2026, 11, 22, 10, 0, 0), "view", user_id=1, user_session="t1", offset=1, brand="samsung"),
            make_event(datetime(2026, 11, 22, 10, 1, 0), "view", user_id=2, user_session="t2", offset=2, brand="samsung"),
            make_event(datetime(2026, 11, 22, 10, 2, 0), "view", user_id=3, user_session="t3", offset=3, brand="apple"),
            make_event(datetime(2026, 11, 22, 10, 3, 0), "view", user_id=4, user_session="t4", offset=4, brand=None),
        ]
        test_rows = [
            # 'xiaomi' fréquent en Test mais absent du Train -> doit devenir 'other'
            make_event(datetime(2026, 11, 22, 10, 4, 0), "view", user_id=5, user_session="te1", offset=5, brand="xiaomi"),
            make_event(datetime(2026, 11, 22, 10, 5, 0), "view", user_id=6, user_session="te2", offset=6, brand="xiaomi"),
            make_event(datetime(2026, 11, 22, 10, 6, 0), "view", user_id=7, user_session="te3", offset=7, brand="apple"),
            make_event(datetime(2026, 11, 22, 10, 7, 0), "view", user_id=8, user_session="te4", offset=8, brand=None),
        ]
        tr_df = self._df(train_rows)
        te_df = self._df(test_rows)
        tr_ex = add_brand_column(build_ml_examples_v2(tr_df), tr_df)
        te_ex = add_brand_column(build_ml_examples_v2(te_df), te_df)

        # Top-1 sur Train doit être uniquement ['samsung']
        tr_out, te_out, top_brands = fit_top_n_brands_on_train(tr_ex, te_ex, top_n=1)
        self.assertEqual(top_brands, ["samsung"])

        te_map = {r["user_session"]: r["brand_grouped"] for r in te_out.collect()}
        self.assertEqual(te_map["te1"], "other")   # marque inconnue du Train
        self.assertEqual(te_map["te3"], "other")   # hors Top-1 sur Train
        self.assertEqual(te_map["te4"], "unknown") # null reste 'unknown'

    def test_03_end_to_end_cfg10_vs_cfg10_brand(self):
        """Vérifie la comparaison bout-en-bout cfg10 vs cfg10 + brand au seuil 0.075."""
        rows = []
        for u in range(1, 41):
            cat = "electronics.smartphone" if u % 2 == 0 else "appliances.kitchen"
            b = ["samsung", "apple", "xiaomi", None][u % 4]
            rows.append(
                make_event(
                    datetime(2026, 11, 22, 10, 0, 0),
                    "view",
                    user_id=u,
                    user_session=f"s_{u}",
                    offset=u,
                    price=15.0 * u,
                    category_code=cat,
                    brand=b,
                )
            )
            if u % 4 == 0:
                rows.append(
                    make_event(
                        datetime(2026, 11, 22, 10, 3, 0),
                        "purchase",
                        user_id=u,
                        user_session=f"s_{u}",
                        offset=u + 100,
                        category_code=cat,
                        brand=b,
                    )
                )

        df = self._df(rows)
        raw_v2 = add_h3b_history_ratios(build_ml_examples_v2(df))
        ex = add_brand_column(add_h2_category_columns(apply_h1_numeric_transforms(raw_v2), df), df)
        train_df, test_df = split_train_test_by_user(ex, train_ratio=0.8)

        rows_out, top_brands, _, _ = run_cfg10_brand_comparison(
            train_df, test_df, top_n=2, input_path="test_brand", max_iter=20
        )

        self.assertEqual(len(rows_out), 2)
        by_id = {r["model_id"]: r for r in rows_out}
        self.assertEqual(by_id["cfg10"]["op_threshold"], 0.075)
        self.assertEqual(by_id["cfg10_brand"]["op_threshold"], 0.075)
        self.assertGreater(by_id["cfg10_brand"]["num_features"], by_id["cfg10"]["num_features"])
        self.assertLessEqual(len(top_brands), 2)


if __name__ == "__main__":
    unittest.main()
