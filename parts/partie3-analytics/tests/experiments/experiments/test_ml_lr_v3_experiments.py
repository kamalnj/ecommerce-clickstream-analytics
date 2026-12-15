"""Tests unitaires pour ml_lr_v3_experiments.py (Expérience H1).

Vérifie :
1. Imputation neutre (0.0) de log_seconds_since_last_event pour les nouveaux utilisateurs.
2. Préservation de log_seconds_since_last_event pour les utilisateurs récurrents.
3. Transformation log1p exacte sur price, user_past_purchases, user_past_carts, user_past_events.
4. Gestion robuste de price = 0.0 sans NaN/Inf.
5. Entraînement bout-en-bout de train_lr_v3_h1 sur un dataset synthétique.
"""
import math
import sys
import unittest
from datetime import datetime
from pathlib import Path

from pyspark.sql import SparkSession

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "jobs" / "experiments"))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from ml_lr_v3_experiments import (
    H5_MODELS_SPEC,
    add_h2_category_columns,
    add_h3a_relative_price,
    add_h3b_history_ratios,
    apply_h1_numeric_transforms,
    build_h4_grid,
    compute_class_weights_on_train,
    run_h4_tuning,
    run_h5_evaluation,
    split_train_fit_val_by_user,
    train_lr_v3_h1,
    train_lr_v3_h2,
    train_lr_v3_h3a,
    train_lr_v3_h3b,
    verify_h5_data_contract,
)
from ml_purchase_prediction_v2 import build_ml_examples_v2, split_train_test_by_user
from test_ml_purchase_prediction_v2 import SILVER_SCHEMA, make_event


class TestMLLRv3ExperimentsH1(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("TestMLLRv3H1")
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

    def test_01_new_user_recency_imputed_to_zero_and_log1p_price(self):
        """Un nouvel utilisateur a log_seconds_since_last_event=0.0 et price=log1p(price)."""
        rows = [
            make_event(
                datetime(2026, 11, 22, 10, 0, 0),
                "view",
                user_id=101,
                user_session="s_new",
                offset=1,
                price=99.0,
            )
        ]
        ex_v2 = build_ml_examples_v2(self._df(rows))
        ex_h1 = apply_h1_numeric_transforms(ex_v2).collect()[0]

        self.assertEqual(ex_h1["is_returning_user"], 0.0)
        self.assertEqual(ex_h1["log_seconds_since_last_event"], 0.0)
        self.assertAlmostEqual(ex_h1["price"], math.log1p(99.0), places=5)
        self.assertEqual(ex_h1["user_past_events"], 0.0)
        self.assertEqual(ex_h1["user_past_carts"], 0.0)
        self.assertEqual(ex_h1["user_past_purchases"], 0.0)

    def test_02_returning_user_log1p_counters_and_preserved_recency(self):
        """Un utilisateur récurrent garde sa récence et reçoit log1p sur ses compteurs."""
        rows = [
            # Session passée : 1 view, 2 carts, 1 purchase (4 événements)
            make_event(datetime(2026, 11, 22, 9, 0, 0), "view", user_id=102, user_session="s_1", offset=1),
            make_event(datetime(2026, 11, 22, 9, 2, 0), "cart", user_id=102, user_session="s_1", offset=2),
            make_event(datetime(2026, 11, 22, 9, 4, 0), "cart", user_id=102, user_session="s_1", offset=3),
            make_event(datetime(2026, 11, 22, 9, 5, 0), "purchase", user_id=102, user_session="s_1", offset=4),
            # Session courante 600s plus tard
            make_event(datetime(2026, 11, 22, 9, 15, 0), "view", user_id=102, user_session="s_2", offset=5, price=0.0),
        ]
        ex_v2 = build_ml_examples_v2(self._df(rows))
        ex_h1 = (
            apply_h1_numeric_transforms(ex_v2)
            .filter("user_session = 's_2'")
            .collect()[0]
        )

        self.assertEqual(ex_h1["is_returning_user"], 1.0)
        self.assertAlmostEqual(ex_h1["log_seconds_since_last_event"], math.log1p(600.0), places=4)
        self.assertAlmostEqual(ex_h1["price"], 0.0, places=5)
        self.assertAlmostEqual(ex_h1["user_past_events"], math.log1p(4.0), places=5)
        self.assertAlmostEqual(ex_h1["user_past_carts"], math.log1p(2.0), places=5)
        self.assertAlmostEqual(ex_h1["user_past_purchases"], math.log1p(1.0), places=5)

    def test_03_train_lr_v3_h1_end_to_end(self):
        """Vérifie l'entraînement complet de LR v3 H1 sur données synthétiques."""
        rows = []
        for u in range(1, 25):
            rows.append(
                make_event(
                    datetime(2026, 11, 22, 10, 0, 0),
                    "view",
                    user_id=u,
                    user_session=f"s_{u}",
                    offset=u,
                    price=10.0 * u,
                )
            )
            if u % 4 == 0:
                rows.append(
                    make_event(
                        datetime(2026, 11, 22, 10, 5, 0),
                        "purchase",
                        user_id=u,
                        user_session=f"s_{u}",
                        offset=u + 100,
                    )
                )

        examples_h1 = apply_h1_numeric_transforms(build_ml_examples_v2(self._df(rows)))
        train_df, test_df = split_train_test_by_user(examples_h1, train_ratio=0.7)

        model, metrics, preds = train_lr_v3_h1(train_df, test_df, input_path="test_h1")
        self.assertIsNotNone(model)
        self.assertEqual(metrics["model_name"], "LogisticRegression_v3_H1")
        self.assertEqual(metrics["num_features"], 11)
        self.assertEqual(preds.count(), test_df.count())

    def test_04_h2_category_extraction(self):
        """Vérifie l'extraction de cat_l1 et cat_l2 (avec gestion de None et niveau unique)."""
        rows = [
            make_event(
                datetime(2026, 11, 22, 10, 0, 0),
                "view",
                user_id=201,
                user_session="s_full",
                offset=1,
                category_code="electronics.smartphone",
            ),
            make_event(
                datetime(2026, 11, 22, 10, 1, 0),
                "view",
                user_id=202,
                user_session="s_null",
                offset=2,
                category_code=None,
            ),
            make_event(
                datetime(2026, 11, 22, 10, 2, 0),
                "view",
                user_id=203,
                user_session="s_single",
                offset=3,
                category_code="sport",
            ),
        ]
        df = self._df(rows)
        ex = add_h2_category_columns(apply_h1_numeric_transforms(build_ml_examples_v2(df)), df)
        by_sess = {r["user_session"]: (r["cat_l1"], r["cat_l2"]) for r in ex.collect()}

        self.assertEqual(by_sess["s_full"], ("electronics", "smartphone"))
        self.assertEqual(by_sess["s_null"], ("unknown", "unknown"))
        self.assertEqual(by_sess["s_single"], ("sport", "unknown"))

    def test_05_train_lr_v3_h2_handles_unseen_categories(self):
        """Vérifie que LR v3 H2 s'entraîne et gère une catégorie inconnue dans le test."""
        rows = []
        for u in range(1, 31):
            cat = "electronics.smartphone" if u % 2 == 0 else "appliances.kitchen"
            # Injecter une catégorie jamais vue dans train sur un utilisateur de test
            if u == 29:
                cat = "unseen_l1.unseen_l2"
            rows.append(
                make_event(
                    datetime(2026, 11, 22, 10, 0, 0),
                    "view",
                    user_id=u,
                    user_session=f"s_{u}",
                    offset=u,
                    price=15.0 * u,
                    category_code=cat,
                )
            )
            if u % 4 == 0:
                rows.append(
                    make_event(
                        datetime(2026, 11, 22, 10, 5, 0),
                        "purchase",
                        user_id=u,
                        user_session=f"s_{u}",
                        offset=u + 100,
                        category_code=cat,
                    )
                )

        df = self._df(rows)
        examples_h2 = add_h2_category_columns(apply_h1_numeric_transforms(build_ml_examples_v2(df)), df)
        train_df, test_df = split_train_test_by_user(examples_h2, train_ratio=0.7)

        model, metrics, preds = train_lr_v3_h2(train_df, test_df, input_path="test_h2")
        self.assertIsNotNone(model)
        self.assertEqual(metrics["model_name"], "LogisticRegression_v3_H2")
        self.assertGreater(metrics["num_features"], 11)
        self.assertEqual(preds.count(), test_df.count())

    def test_06_h3a_relative_price_no_test_leakage(self):
        """H3-A : Les moyennes de catégorie sont calculées sur Train uniquement (zéro fuite Test)."""
        train_rows = [
            make_event(datetime(2026, 11, 22, 10, 0, 0), "view", user_id=1, user_session="t1", offset=1, price=10.0, category_code="electronics.phone"),
            make_event(datetime(2026, 11, 22, 10, 1, 0), "view", user_id=2, user_session="t2", offset=2, price=30.0, category_code="electronics.tv"),
        ]
        test_rows = [
            # Même catégorie avec prix très différent (ne doit pas influencer la moyenne Train)
            make_event(datetime(2026, 11, 22, 10, 2, 0), "view", user_id=3, user_session="te1", offset=3, price=999.0, category_code="electronics.phone"),
            # Catégorie absente du Train -> repli sur la moyenne globale du Train
            make_event(datetime(2026, 11, 22, 10, 3, 0), "view", user_id=4, user_session="te2", offset=4, price=20.0, category_code="sport.shoes"),
        ]
        tr_df = self._df(train_rows)
        te_df = self._df(test_rows)
        tr_ex = add_h2_category_columns(apply_h1_numeric_transforms(build_ml_examples_v2(tr_df)), tr_df)
        te_ex = add_h2_category_columns(apply_h1_numeric_transforms(build_ml_examples_v2(te_df)), te_df)

        tr_out, te_out = add_h3a_relative_price(tr_ex, te_ex)

        expected_train_mean = 0.5 * (math.log1p(10.0) + math.log1p(30.0))
        te_map = {r["user_session"]: r["price_relative_category"] for r in te_out.collect()}
        self.assertAlmostEqual(te_map["te1"], math.log1p(999.0) - expected_train_mean, places=5)
        self.assertAlmostEqual(te_map["te2"], math.log1p(20.0) - expected_train_mean, places=5)

    def test_07_h3b_history_ratios_exact(self):
        """H3-B : Les ratios historiques utilisent les compteurs bruts sans fuite et gardent H2."""
        rows = [
            # Session passée : 4 événements (1 view, 2 carts, 1 purchase)
            make_event(datetime(2026, 11, 22, 9, 0, 0), "view", user_id=301, user_session="s1", offset=1),
            make_event(datetime(2026, 11, 22, 9, 2, 0), "cart", user_id=301, user_session="s1", offset=2),
            make_event(datetime(2026, 11, 22, 9, 4, 0), "cart", user_id=301, user_session="s1", offset=3),
            make_event(datetime(2026, 11, 22, 9, 5, 0), "purchase", user_id=301, user_session="s1", offset=4),
            # Session courante
            make_event(datetime(2026, 11, 22, 10, 0, 0), "view", user_id=301, user_session="s2", offset=5),
            # Nouvel utilisateur
            make_event(datetime(2026, 11, 22, 10, 5, 0), "view", user_id=302, user_session="s_new", offset=6),
        ]
        df = self._df(rows)
        ex = add_h2_category_columns(
            apply_h1_numeric_transforms(add_h3b_history_ratios(build_ml_examples_v2(df))), df
        )
        by_sess = {r["user_session"]: r for r in ex.collect()}

        self.assertAlmostEqual(by_sess["s2"]["user_past_purchase_rate"], 0.25, places=5)
        self.assertAlmostEqual(by_sess["s2"]["user_past_cart_rate"], 0.50, places=5)
        self.assertAlmostEqual(by_sess["s2"]["user_past_events"], math.log1p(4.0), places=5)
        self.assertEqual(by_sess["s_new"]["user_past_purchase_rate"], 0.0)
        self.assertEqual(by_sess["s_new"]["user_past_cart_rate"], 0.0)

    def test_08_h4_grid_has_18_valid_configs(self):
        """H4 : La grille contient exactement les 18 combinaisons attendues."""
        grid = build_h4_grid()
        self.assertEqual(len(grid), 18)
        unique_tuples = {
            (c["use_weighting"], c["regParam"], c["elasticNetParam"]) for c in grid
        }
        self.assertEqual(len(unique_tuples), 18)

    def test_09_h4_split_train_fit_val_reproducible_and_disjoint(self):
        """H4 : Train-Fit / Validation / Test sont reproductibles et sans chevauchement user_id."""
        rows = [
            make_event(datetime(2026, 11, 22, 10, 0, 0), "view", user_id=u, user_session=f"s_{u}", offset=u)
            for u in range(1, 101)
        ]
        ex = build_ml_examples_v2(self._df(rows))
        train_df, test_df = split_train_test_by_user(ex, train_ratio=0.8)
        tf1, val1 = split_train_fit_val_by_user(train_df, train_fit_ratio=0.8, seed="h4_val")
        tf2, val2 = split_train_fit_val_by_user(train_df, train_fit_ratio=0.8, seed="h4_val")

        u_tf1 = {r["user_id"] for r in tf1.select("user_id").collect()}
        u_val1 = {r["user_id"] for r in val1.select("user_id").collect()}
        u_test = {r["user_id"] for r in test_df.select("user_id").collect()}
        u_tf2 = {r["user_id"] for r in tf2.select("user_id").collect()}
        u_val2 = {r["user_id"] for r in val2.select("user_id").collect()}

        self.assertEqual(u_tf1, u_tf2)
        self.assertEqual(u_val1, u_val2)
        self.assertEqual(len(u_tf1 & u_val1), 0)
        self.assertEqual(len(u_tf1 & u_test), 0)
        self.assertEqual(len(u_val1 & u_test), 0)
        self.assertGreater(len(u_tf1), 0)
        self.assertGreater(len(u_val1), 0)

    def test_10_h4_class_weights_computed_only_on_train_fit(self):
        """H4 : Les poids sont calculés exactement selon N / (2 * N_c) sur Train-Fit."""
        rows = []
        for u in range(1, 11):  # 10 users : 2 positifs, 8 négatifs
            rows.append(make_event(datetime(2026, 11, 22, 10, 0, 0), "view", user_id=u, user_session=f"s_{u}", offset=u))
            if u <= 2:
                rows.append(make_event(datetime(2026, 11, 22, 10, 2, 0), "purchase", user_id=u, user_session=f"s_{u}", offset=u + 50))

        ex = build_ml_examples_v2(self._df(rows))
        weighted_df, info = compute_class_weights_on_train(ex)

        self.assertEqual(info["n_train_fit"], 10)
        self.assertEqual(info["n_pos"], 2)
        self.assertEqual(info["n_neg"], 8)
        self.assertAlmostEqual(info["w_pos"], 10.0 / 4.0, places=5)
        self.assertAlmostEqual(info["w_neg"], 10.0 / 16.0, places=5)

    def test_11_h4_tuning_end_to_end_and_metric_consistency(self):
        """H4 : Vérifie l'exécution du tuning sur Validation et la cohérence des métriques."""
        rows = []
        for u in range(1, 41):
            cat = "electronics.smartphone" if u % 2 == 0 else "appliances.kitchen"
            rows.append(
                make_event(
                    datetime(2026, 11, 22, 10, 0, 0),
                    "view",
                    user_id=u,
                    user_session=f"s_{u}",
                    offset=u,
                    price=20.0 * u,
                    category_code=cat,
                )
            )
            if u % 3 == 0:
                rows.append(
                    make_event(
                        datetime(2026, 11, 22, 10, 3, 0),
                        "purchase",
                        user_id=u,
                        user_session=f"s_{u}",
                        offset=u + 100,
                        category_code=cat,
                    )
                )

        df = self._df(rows)
        ex = add_h2_category_columns(
            apply_h1_numeric_transforms(add_h3b_history_ratios(build_ml_examples_v2(df))), df
        )
        train_fit_df, val_df = split_train_fit_val_by_user(ex, train_fit_ratio=0.7, seed="h4_val")

        mini_grid = [
            {"use_weighting": True, "regParam": 0.01, "elasticNetParam": 0.0},
            {"use_weighting": False, "regParam": 0.01, "elasticNetParam": 0.5},
        ]
        results, best_rec, thr_scan, prep_model, best_lr_model, _ = run_h4_tuning(
            train_fit_df, val_df, grid=mini_grid, max_iter=20
        )

        self.assertEqual(len(results), 2)
        self.assertIsNotNone(prep_model)
        self.assertIsNotNone(best_lr_model)
        self.assertGreater(len(thr_scan), 10)
        for r in results:
            self.assertEqual(r["tp_050"] + r["fp_050"] + r["fn_050"] + r["tn_050"], r["val_size"])
            self.assertEqual(r["tp_best"] + r["fp_best"] + r["fn_best"] + r["tn_best"], r["val_size"])
        expected_best = max(results, key=lambda r: (r["pr_auc"], r["roc_auc"]))
        self.assertEqual(best_rec["config_id"], expected_best["config_id"])

    def test_12_h5_data_contract_check(self):
        """H5 : Le contrôle de contrat valide les comptes exacts et bloque tout chevauchement."""
        rows = []
        for u in range(1, 21):
            rows.append(make_event(datetime(2026, 11, 22, 10, 0, 0), "view", user_id=u, user_session=f"s_{u}", offset=u))
            if u % 5 == 0:
                rows.append(make_event(datetime(2026, 11, 22, 10, 2, 0), "purchase", user_id=u, user_session=f"s_{u}", offset=u + 50))
        ex = build_ml_examples_v2(self._df(rows))
        train_df, test_df = split_train_test_by_user(ex, train_ratio=0.8)

        n_tr = train_df.count()
        n_te = test_df.count()
        n_te_pos = test_df.filter("label = 1.0").count()

        stats = verify_h5_data_contract(train_df, test_df, n_tr, n_te, n_te_pos)
        self.assertEqual(stats["user_overlap"], 0)

        with self.assertRaises(ValueError):
            verify_h5_data_contract(train_df, test_df, n_tr + 1, n_te, n_te_pos)

        with self.assertRaises(ValueError):
            verify_h5_data_contract(train_df, train_df, n_tr, n_tr, None)

    def test_13_h5_evaluation_end_to_end_three_models(self):
        """H5 : Réentraînement et évaluation des 3 modèles avec seuils H4 figés (0.55, 0.075)."""
        rows = []
        for u in range(1, 41):
            cat = "electronics.smartphone" if u % 2 == 0 else "appliances.kitchen"
            rows.append(
                make_event(
                    datetime(2026, 11, 22, 10, 0, 0),
                    "view",
                    user_id=u,
                    user_session=f"s_{u}",
                    offset=u,
                    price=15.0 * u,
                    category_code=cat,
                )
            )
            if u % 4 == 0:
                rows.append(
                    make_event(
                        datetime(2026, 11, 22, 10, 4, 0),
                        "purchase",
                        user_id=u,
                        user_session=f"s_{u}",
                        offset=u + 100,
                        category_code=cat,
                    )
                )

        df = self._df(rows)
        ex = add_h2_category_columns(
            apply_h1_numeric_transforms(add_h3b_history_ratios(build_ml_examples_v2(df))), df
        )
        train_df, test_df = split_train_test_by_user(ex, train_ratio=0.8)

        rows_out, prep_model, trained_models, _ = run_h5_evaluation(
            train_df, test_df, models_spec=H5_MODELS_SPEC, input_path="test_h5", max_iter=20
        )

        self.assertEqual(len(rows_out), 3)
        self.assertIsNotNone(prep_model)
        self.assertEqual(set(trained_models.keys()), {"h3b_ref", "cfg14", "cfg10"})

        by_id = {r["model_id"]: r for r in rows_out}
        self.assertEqual(by_id["h3b_ref"]["op_threshold"], 0.55)
        self.assertEqual(by_id["cfg14"]["op_threshold"], 0.075)
        self.assertEqual(by_id["cfg10"]["op_threshold"], 0.075)

        for r in rows_out:
            self.assertEqual(r["tp_050"] + r["fp_050"] + r["fn_050"] + r["tn_050"], r["test_size"])
            self.assertEqual(r["tp_op"] + r["fp_op"] + r["fn_op"] + r["tn_op"], r["test_size"])


if __name__ == "__main__":
    unittest.main()
