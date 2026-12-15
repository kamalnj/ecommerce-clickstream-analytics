"""Expérimentations isolées LR v3 (Phases H1, H2, H3-A, H3-B).

Ce script ne modifie ni v1 (ml_purchase_prediction.py), ni v2 (ml_purchase_prediction_v2.py),
ni les couches Silver/Gold. Il réutilise build_ml_examples_v2 et split_train_test_by_user
à l'identique pour garantir une comparaison parfaitement équitable.

Expériences disponibles :
  - H1   : Correction des features numériques (log1p + récence neutre à 0.0).
  - H2   : Base H1 + encodage catégoriel sans fuite (OneHot cat_l1, cat_l2).
  - H3-A : Base H2 + price_relative_category (moyenne log1p(price) par cat_l1 calculée sur Train seul).
  - H3-B : Base H2 + ratios historiques (user_past_purchase_rate, user_past_cart_rate).
"""
import argparse
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import OneHotEncoder, StandardScaler, StringIndexer, VectorAssembler
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType

sys.path.insert(0, str(Path(__file__).resolve().parent))

from ml_purchase_prediction_v2 import (
    FEATURES_V2,
    _div,
    build_ml_examples_v2,
    compute_metrics,
    split_train_test_by_user,
)


def apply_h1_numeric_transforms(examples_df):
    """Applique les transformations numériques H1 sans fuite de données."""
    return (
        examples_df
        .withColumn("price", F.log1p(F.greatest(F.col("price"), F.lit(0.0))))
        .withColumn("user_past_purchases", F.log1p(F.greatest(F.col("user_past_purchases"), F.lit(0.0))))
        .withColumn("user_past_carts", F.log1p(F.greatest(F.col("user_past_carts"), F.lit(0.0))))
        .withColumn("user_past_events", F.log1p(F.greatest(F.col("user_past_events"), F.lit(0.0))))
        .withColumn(
            "log_seconds_since_last_event",
            F.when(F.col("is_returning_user") == 0.0, F.lit(0.0))
            .otherwise(F.col("log_seconds_since_last_event")),
        )
    )


def add_h2_category_columns(examples_df, events_df):
    """Enrichit les exemples avec cat_l1 et cat_l2 du 1er événement éligible (T0).

    - cat_l1 : 1er niveau de category_code (ou 'unknown' si null/vide)
    - cat_l2 : 2e niveau de category_code (ou 'unknown' si absent/null)
    """
    w_session = Window.partitionBy("user_id", "user_session").orderBy(
        "event_time", "kafka_partition", "kafka_offset"
    )
    first_cats = (
        events_df.withColumn("rn", F.row_number().over(w_session))
        .filter((F.col("rn") == 1) & F.col("event_type").isin("view", "cart"))
        .withColumn("_parts", F.split(F.col("category_code"), r"\."))
        .withColumn(
            "cat_l1",
            F.when(
                F.col("category_code").isNull() | (F.trim(F.col("category_code")) == ""),
                F.lit("unknown"),
            ).otherwise(F.coalesce(F.col("_parts").getItem(0), F.lit("unknown"))),
        )
        .withColumn(
            "cat_l2",
            F.when(
                F.col("category_code").isNull() | (F.trim(F.col("category_code")) == ""),
                F.lit("unknown"),
            ).otherwise(F.coalesce(F.col("_parts").getItem(1), F.lit("unknown"))),
        )
        .select("user_id", "user_session", "cat_l1", "cat_l2")
    )
    return examples_df.join(first_cats, on=["user_id", "user_session"], how="inner")


def train_lr_v3_h1(train_df, test_df, input_path=""):
    """Entraîne Logistic Regression v3 (H1) avec exactement le même protocole que LR v2."""
    train_counts = {
        float(r["label"]): r["count"]
        for r in train_df.groupBy("label").count().collect()
    }
    if set(train_counts.keys()) != {0.0, 1.0}:
        raise ValueError(f"Les deux classes doivent être présentes dans train ({train_counts}).")

    n_train = sum(train_counts.values())
    n_test = test_df.count()

    weighted_train = train_df.withColumn(
        "weight",
        F.when(F.col("label") == 1.0, n_train / (2.0 * train_counts[1.0]))
        .otherwise(n_train / (2.0 * train_counts[0.0])),
    )

    assembler = VectorAssembler(inputCols=FEATURES_V2, outputCol="features_raw")
    scaler = StandardScaler(
        inputCol="features_raw", outputCol="features", withStd=True, withMean=False
    )
    lr = LogisticRegression(
        featuresCol="features",
        labelCol="label",
        weightCol="weight",
        maxIter=50,
        regParam=0.01,
    )
    pipeline = Pipeline(stages=[assembler, scaler, lr])

    start_t = time.time()
    print("Entraînement de Logistic Regression v3 (H1)...", flush=True)
    fitted_model = pipeline.fit(weighted_train)
    training_time = time.time() - start_t

    print("Évaluation LR v3 (H1) sur le jeu de test...", flush=True)
    predictions = fitted_model.transform(test_df).cache()

    metrics = compute_metrics(
        predictions,
        model_name="LogisticRegression_v3_H1",
        training_time_sec=training_time,
        train_size=n_train,
        test_size=n_test,
        input_path=input_path,
    )
    predictions_out = predictions.select(
        "user_id", "user_session", "label", "prediction", "probability"
    )
    return fitted_model, metrics, predictions_out


def add_h3a_relative_price(train_df, test_df):
    """H3-A : Calcule price_relative_category STRICTEMENT sur Train, puis l'applique à Train et Test.

    Formule : price_relative_category = price - mean_cat_log_price (où price = log1p(price)).
    Pour toute catégorie inconnue dans Test, repli sur la moyenne globale du Train.
    """
    global_mean = float(train_df.agg(F.avg("price")).collect()[0][0] or 0.0)
    cat_means = train_df.groupBy("cat_l1").agg(F.avg("price").alias("_cat_mean_log_price"))

    def _apply(df):
        return (
            df.join(cat_means, on="cat_l1", how="left")
            .withColumn(
                "price_relative_category",
                F.col("price") - F.coalesce(F.col("_cat_mean_log_price"), F.lit(global_mean)),
            )
            .drop("_cat_mean_log_price")
        )

    return _apply(train_df), _apply(test_df)


def add_h3b_history_ratios(raw_v2_df):
    """H3-B : Calcule user_past_purchase_rate et user_past_cart_rate sur les compteurs bruts.

    Doit être appelée AVANT apply_h1_numeric_transforms afin d'utiliser les compteurs exacts
    des sessions antérieures admissibles tout en conservant les features brutes transformées de H2.
    """
    return (
        raw_v2_df
        .withColumn(
            "user_past_purchase_rate",
            F.when(
                F.col("user_past_events") > 0.0,
                F.col("user_past_purchases") / F.col("user_past_events"),
            ).otherwise(F.lit(0.0)),
        )
        .withColumn(
            "user_past_cart_rate",
            F.when(
                F.col("user_past_events") > 0.0,
                F.col("user_past_carts") / F.col("user_past_events"),
            ).otherwise(F.lit(0.0)),
        )
    )


def _train_lr_v3_with_categories(train_df, test_df, numeric_cols, model_name, input_path=""):
    """Pipeline commun LR v3 avec scaling numérique et OneHot(cat_l1, cat_l2)."""
    train_counts = {
        float(r["label"]): r["count"]
        for r in train_df.groupBy("label").count().collect()
    }
    if set(train_counts.keys()) != {0.0, 1.0}:
        raise ValueError(f"Les deux classes doivent être présentes dans train ({train_counts}).")

    n_train = sum(train_counts.values())
    n_test = test_df.count()

    weighted_train = train_df.withColumn(
        "weight",
        F.when(F.col("label") == 1.0, n_train / (2.0 * train_counts[1.0]))
        .otherwise(n_train / (2.0 * train_counts[0.0])),
    )

    num_assembler = VectorAssembler(inputCols=numeric_cols, outputCol="num_features_raw")
    num_scaler = StandardScaler(
        inputCol="num_features_raw", outputCol="num_features_scaled", withStd=True, withMean=False
    )
    cat_indexer = StringIndexer(
        inputCols=["cat_l1", "cat_l2"],
        outputCols=["cat_l1_idx", "cat_l2_idx"],
        handleInvalid="keep",
    )
    cat_encoder = OneHotEncoder(
        inputCols=["cat_l1_idx", "cat_l2_idx"],
        outputCols=["cat_l1_ohe", "cat_l2_ohe"],
        handleInvalid="keep",
    )
    final_assembler = VectorAssembler(
        inputCols=["num_features_scaled", "cat_l1_ohe", "cat_l2_ohe"],
        outputCol="features",
    )
    lr = LogisticRegression(
        featuresCol="features",
        labelCol="label",
        weightCol="weight",
        maxIter=50,
        regParam=0.01,
    )
    pipeline = Pipeline(
        stages=[num_assembler, num_scaler, cat_indexer, cat_encoder, final_assembler, lr]
    )

    start_t = time.time()
    print(f"Entraînement de {model_name} ({len(numeric_cols)} num + OneHot cat_l1/cat_l2)...", flush=True)
    fitted_model = pipeline.fit(weighted_train)
    training_time = time.time() - start_t

    print(f"Évaluation {model_name} sur le jeu de test...", flush=True)
    predictions = fitted_model.transform(test_df).cache()

    metrics = compute_metrics(
        predictions,
        model_name=model_name,
        training_time_sec=training_time,
        train_size=n_train,
        test_size=n_test,
        input_path=input_path,
    )
    metrics["num_features"] = int(predictions.select("features").first()["features"].size)

    predictions_out = predictions.select(
        "user_id", "user_session", "label", "prediction", "probability"
    )
    return fitted_model, metrics, predictions_out


def train_lr_v3_h2(train_df, test_df, input_path=""):
    """Entraîne Logistic Regression v3 (H2) : base H1 + OneHot(cat_l1, cat_l2)."""
    return _train_lr_v3_with_categories(
        train_df, test_df, FEATURES_V2, "LogisticRegression_v3_H2", input_path
    )


def train_lr_v3_h3a(train_df, test_df, input_path=""):
    """Entraîne Logistic Regression v3 (H3-A) : base H2 + price_relative_category."""
    return _train_lr_v3_with_categories(
        train_df,
        test_df,
        FEATURES_V2 + ["price_relative_category"],
        "LogisticRegression_v3_H3A",
        input_path,
    )


def train_lr_v3_h3b(train_df, test_df, input_path=""):
    """Entraîne Logistic Regression v3 (H3-B) : base H2 + ratios historiques."""
    return _train_lr_v3_with_categories(
        train_df,
        test_df,
        FEATURES_V2 + ["user_past_purchase_rate", "user_past_cart_rate"],
        "LogisticRegression_v3_H3B",
        input_path,
    )


def _load_baseline_row(spark, path, default_name, num_features):
    """Charge une ligne de métriques existante pour le tableau comparatif."""
    row = spark.read.parquet(path).collect()[0].asDict()
    test_size = row.get("test_size", 1)
    test_pos = row.get("test_positives", 0)
    prec = row.get("precision_purchase", 0.0)
    lift = row.get("lift")
    if lift is None:
        lift = _div(prec, _div(test_pos, test_size))
    return {
        "model_name": row.get("model_name") or default_name,
        "training_date": row.get("training_date"),
        "input_path": row.get("input_path"),
        "num_features": row.get("num_features", num_features),
        "train_size": row.get("train_size"),
        "test_size": test_size,
        "test_positives": test_pos,
        "tp": row.get("tp"),
        "tn": row.get("tn"),
        "fp": row.get("fp"),
        "fn": row.get("fn"),
        "accuracy": row.get("accuracy"),
        "precision_purchase": prec,
        "recall_purchase": row.get("recall_purchase"),
        "f1_purchase": row.get("f1_purchase"),
        "lift": lift,
        "roc_auc": row.get("roc_auc"),
        "pr_auc": row.get("pr_auc"),
        "training_time_sec": row.get("training_time_sec"),
    }


def run_experiment(experiment, input_path, output_dir, baseline_paths):
    """Exécute l'expérience choisie (h1, h2, h3a, h3b) et sauvegarde dans HDFS isolé."""
    spark = (
        SparkSession.builder.appName(f"ML-LR-v3-Experiment-{experiment.upper()}")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    output_dir = output_dir.rstrip("/")

    try:
        print(f"Chargement Silver harmonisé : {input_path}", flush=True)
        silver_df = spark.read.parquet(input_path)

        print("Construction des exemples v2...", flush=True)
        raw_v2 = build_ml_examples_v2(silver_df)
        if experiment == "h3b":
            print("Ajout des ratios historiques H3-B (sur compteurs bruts)...", flush=True)
            raw_v2 = add_h3b_history_ratios(raw_v2)

        print("Application des transformations numériques H1...", flush=True)
        examples = apply_h1_numeric_transforms(raw_v2)
        if experiment in ("h2", "h3a", "h3b"):
            print("Ajout des catégories H2 (cat_l1, cat_l2)...", flush=True)
            examples = add_h2_category_columns(examples, silver_df)
        examples = examples.cache()

        print("Split déterministe par user_id (identique v1/v2)...", flush=True)
        train_df, test_df = split_train_test_by_user(examples, train_ratio=0.8)
        train_df = train_df.cache()
        test_df = test_df.cache()

        if experiment == "h3a":
            print("Calcul de price_relative_category (H3-A) sur Train uniquement...", flush=True)
            train_df, test_df = add_h3a_relative_price(train_df, test_df)
            train_df = train_df.cache()
            test_df = test_df.cache()

        print(f"Taille Train : {train_df.count()} | Taille Test : {test_df.count()}", flush=True)

        if experiment == "h1":
            model, metrics, preds = train_lr_v3_h1(train_df, test_df, input_path=input_path)
        elif experiment == "h2":
            model, metrics, preds = train_lr_v3_h2(train_df, test_df, input_path=input_path)
        elif experiment == "h3a":
            model, metrics, preds = train_lr_v3_h3a(train_df, test_df, input_path=input_path)
        else:
            model, metrics, preds = train_lr_v3_h3b(train_df, test_df, input_path=input_path)

        print(f"Sauvegarde des artefacts {experiment.upper()} vers {output_dir}...", flush=True)
        model.write().overwrite().save(f"{output_dir}/model")
        spark.createDataFrame([metrics]).write.mode("overwrite").parquet(f"{output_dir}/metrics")
        preds.write.mode("overwrite").parquet(f"{output_dir}/predictions")

        rows = []
        for name, default_nf, path in baseline_paths:
            if path:
                rows.append(_load_baseline_row(spark, path, name, default_nf))
        rows.append(metrics)

        comp_df = spark.createDataFrame(rows)
        comp_df.write.mode("overwrite").parquet(f"{output_dir}/comparison")
        report_json = json.dumps(rows, indent=2, default=str)
        spark.createDataFrame([{"comparison_json": report_json}]).write.mode("overwrite").parquet(f"{output_dir}/report")

        print("\n" + "=" * 92)
        print(f"               COMPARAISON {experiment.upper()} : PROGRESSION LR")
        print("=" * 92)
        comp_df.select(
            "model_name", "num_features", "roc_auc", "pr_auc",
            "precision_purchase", "recall_purchase", "f1_purchase", "lift",
            "tp", "fp", "fn", "tn", "training_time_sec",
        ).show(truncate=False)

        print(f"[OK] Expérience {experiment.upper()} terminée avec succès.", flush=True)
    finally:
        spark.stop()


# ---------------------------------------------------------------------------
# Phase H4 — Grille 18 configurations & Validation interne (sans toucher Test)
# ---------------------------------------------------------------------------

H4_NUMERIC_COLS = FEATURES_V2 + ["user_past_purchase_rate", "user_past_cart_rate"]
H4_REG_PARAMS = [0.001, 0.01, 0.1]
H4_ELASTIC_NET_PARAMS = [0.0, 0.5, 1.0]
H4_WEIGHTINGS = [True, False]


def build_h4_grid():
    """Construit la grille exacte des 18 configurations H4."""
    grid = []
    for use_w in H4_WEIGHTINGS:
        for reg in H4_REG_PARAMS:
            for enet in H4_ELASTIC_NET_PARAMS:
                grid.append({
                    "regParam": float(reg),
                    "elasticNetParam": float(enet),
                    "use_weighting": bool(use_w),
                })
    return grid


def split_train_fit_val_by_user(train_df, train_fit_ratio=0.8, seed="h4_val"):
    """Divise Train en Train-Fit (80%) et Validation (20%) par user_id avec un sel distinct."""
    threshold = int(round(train_fit_ratio * 10))
    bucket = F.pmod(F.xxhash64(F.lit(seed), F.col("user_id")), F.lit(10))
    train_fit_df = train_df.filter(bucket < threshold)
    val_df = train_df.filter(bucket >= threshold)
    return train_fit_df, val_df


def compute_class_weights_on_train(train_fit_df):
    """Calcule la pondération des classes EXCLUSIVEMENT sur Train-Fit."""
    counts = {
        float(r["label"]): r["count"]
        for r in train_fit_df.groupBy("label").count().collect()
    }
    if set(counts.keys()) != {0.0, 1.0}:
        raise ValueError(f"Les deux classes (0.0 et 1.0) sont requises dans Train-Fit ({counts}).")
    n_total = sum(counts.values())
    w_pos = n_total / (2.0 * counts[1.0])
    w_neg = n_total / (2.0 * counts[0.0])
    weighted_df = train_fit_df.withColumn(
        "weight",
        F.when(F.col("label") == 1.0, F.lit(w_pos)).otherwise(F.lit(w_neg)),
    )
    return weighted_df, {"n_train_fit": int(n_total), "n_pos": int(counts[1.0]), "n_neg": int(counts[0.0]), "w_pos": float(w_pos), "w_neg": float(w_neg)}


def fit_h3b_preprocessing(train_fit_df, numeric_cols=None):
    """Ajuste le pipeline de prétraitement H3B EXCLUSIVEMENT sur Train-Fit."""
    if numeric_cols is None:
        numeric_cols = H4_NUMERIC_COLS
    num_assembler = VectorAssembler(inputCols=numeric_cols, outputCol="num_features_raw")
    num_scaler = StandardScaler(
        inputCol="num_features_raw", outputCol="num_features_scaled", withStd=True, withMean=False
    )
    cat_indexer = StringIndexer(
        inputCols=["cat_l1", "cat_l2"],
        outputCols=["cat_l1_idx", "cat_l2_idx"],
        handleInvalid="keep",
    )
    cat_encoder = OneHotEncoder(
        inputCols=["cat_l1_idx", "cat_l2_idx"],
        outputCols=["cat_l1_ohe", "cat_l2_ohe"],
        handleInvalid="keep",
    )
    final_assembler = VectorAssembler(
        inputCols=["num_features_scaled", "cat_l1_ohe", "cat_l2_ohe"],
        outputCol="features",
    )
    prep_pipeline = Pipeline(
        stages=[num_assembler, num_scaler, cat_indexer, cat_encoder, final_assembler]
    )
    return prep_pipeline.fit(train_fit_df)


def evaluate_thresholds_and_calibration(predictions_df, thresholds=None):
    """Évalue la calibration et les seuils de décision sur un ensemble donné (Validation)."""
    if thresholds is None:
        thresholds = sorted(set([round(0.05 + 0.025 * i, 3) for i in range(29)] + [0.5]))

    get_p1 = F.udf(lambda v: float(v[1]) if v is not None else 0.0, DoubleType())
    scored = predictions_df.withColumn("p1", get_p1(F.col("probability"))).select("label", "p1").cache()

    agg = scored.agg(
        F.count("*").alias("n"),
        F.sum(F.when(F.col("label") == 1.0, 1).otherwise(0)).alias("pos"),
        F.avg("p1").alias("mean_pred_prob"),
        F.avg(F.pow(F.col("p1") - F.col("label"), 2)).alias("brier_score"),
    ).collect()[0]

    n_total = int(agg["n"])
    n_pos = int(agg["pos"] or 0)
    base_rate = _div(n_pos, n_total)
    mean_pred_prob = float(agg["mean_pred_prob"] or 0.0)
    brier_score = float(agg["brier_score"] or 0.0)

    # Récupération locale des paires (p1, label) pour balayer 29 seuils en mémoire sans 29 passes Spark
    pairs = [(float(r["p1"]), float(r["label"])) for r in scored.collect()]
    scored.unpersist()

    rows = []
    for t in thresholds:
        t_f = float(t)
        tp = fp = fn = tn = 0
        for p1, lbl in pairs:
            pred = 1.0 if p1 >= t_f else 0.0
            if lbl == 1.0 and pred == 1.0:
                tp += 1
            elif lbl == 0.0 and pred == 1.0:
                fp += 1
            elif lbl == 1.0 and pred == 0.0:
                fn += 1
            else:
                tn += 1
        prec = _div(tp, tp + fp)
        rec = _div(tp, tp + fn)
        f1 = _div(2.0 * prec * rec, prec + rec)
        acc = _div(tp + tn, n_total)
        lift = _div(prec, base_rate) if base_rate > 0 else 0.0
        rows.append({
            "threshold": t_f,
            "tp": tp, "fp": fp, "fn": fn, "tn": tn,
            "precision": round(prec, 5),
            "recall": round(rec, 5),
            "f1": round(f1, 5),
            "accuracy": round(acc, 5),
            "lift": round(lift, 4),
            "predicted_positive": tp + fp,
        })

    cal_summary = {
        "n_val": n_total,
        "val_positives": n_pos,
        "val_base_rate": round(base_rate, 5),
        "mean_pred_prob": round(mean_pred_prob, 5),
        "brier_score": round(brier_score, 5),
    }
    return rows, cal_summary


def run_h4_tuning(train_fit_df, val_df, grid=None, max_iter=50):
    """Exécute la grille H4 sur Train-Fit / Validation et sélectionne le meilleur modèle."""
    if grid is None:
        grid = build_h4_grid()

    weighted_train_fit, weight_info = compute_class_weights_on_train(train_fit_df)
    prep_model = fit_h3b_preprocessing(weighted_train_fit, H4_NUMERIC_COLS)

    train_vec = prep_model.transform(weighted_train_fit).select("label", "weight", "features").cache()
    val_vec = prep_model.transform(val_df).select("user_id", "user_session", "label", "features").cache()

    n_train_fit = train_vec.count()
    n_val = val_vec.count()
    num_features = int(train_vec.select("features").first()["features"].size)

    eval_roc = BinaryClassificationEvaluator(metricName="areaUnderROC", rawPredictionCol="rawPrediction", labelCol="label")
    eval_pr = BinaryClassificationEvaluator(metricName="areaUnderPR", rawPredictionCol="rawPrediction", labelCol="label")

    results = []
    trained_models = {}

    for idx, cfg in enumerate(grid, start=1):
        reg = cfg["regParam"]
        enet = cfg["elasticNetParam"]
        use_w = cfg["use_weighting"]
        cfg_id = f"cfg_{idx:02d}_w{int(use_w)}_reg{reg}_en{enet}"

        lr = LogisticRegression(
            featuresCol="features",
            labelCol="label",
            maxIter=max_iter,
            regParam=reg,
            elasticNetParam=enet,
        )
        if use_w:
            lr = lr.setWeightCol("weight")

        start_t = time.time()
        lr_model = lr.fit(train_vec)
        train_sec = round(time.time() - start_t, 2)

        val_preds = lr_model.transform(val_vec).cache()
        roc_auc = float(eval_roc.evaluate(val_preds))
        pr_auc = float(eval_pr.evaluate(val_preds))

        thr_rows, cal = evaluate_thresholds_and_calibration(val_preds)
        val_preds.unpersist()

        row_05 = next(r for r in thr_rows if abs(r["threshold"] - 0.5) < 1e-6)
        best_f1_row = max(thr_rows, key=lambda r: (r["f1"], r["precision"]))

        record = {
            "config_id": cfg_id,
            "use_weighting": use_w,
            "regParam": reg,
            "elasticNetParam": enet,
            "num_features": num_features,
            "train_fit_size": n_train_fit,
            "val_size": n_val,
            "val_positives": cal["val_positives"],
            "roc_auc": round(roc_auc, 5),
            "pr_auc": round(pr_auc, 5),
            "brier_score": cal["brier_score"],
            "mean_pred_prob": cal["mean_pred_prob"],
            "val_base_rate": cal["val_base_rate"],
            # Métriques au seuil historique 0.50
            "prec_at_050": row_05["precision"],
            "rec_at_050": row_05["recall"],
            "f1_at_050": row_05["f1"],
            "lift_at_050": row_05["lift"],
            "tp_050": row_05["tp"],
            "fp_050": row_05["fp"],
            "fn_050": row_05["fn"],
            "tn_050": row_05["tn"],
            # Meilleur seuil F1 sur Validation
            "best_val_threshold": best_f1_row["threshold"],
            "prec_at_best_f1": best_f1_row["precision"],
            "rec_at_best_f1": best_f1_row["recall"],
            "best_val_f1": best_f1_row["f1"],
            "lift_at_best_f1": best_f1_row["lift"],
            "tp_best": best_f1_row["tp"],
            "fp_best": best_f1_row["fp"],
            "fn_best": best_f1_row["fn"],
            "tn_best": best_f1_row["tn"],
            "training_time_sec": train_sec,
        }
        results.append(record)
        trained_models[cfg_id] = (lr_model, thr_rows)
        print(
            f"[{idx:02d}/{len(grid)}] {cfg_id} -> PR-AUC={pr_auc:.5f} | ROC-AUC={roc_auc:.5f} "
            f"| F1@0.5={row_05['f1']:.4f} | BestF1={best_f1_row['f1']:.4f}@{best_f1_row['threshold']}",
            flush=True,
        )

    train_vec.unpersist()
    val_vec.unpersist()

    # Sélection 1 : PR-AUC sur Validation (indépendant du seuil)
    best_record = max(results, key=lambda r: (r["pr_auc"], r["roc_auc"]))
    best_lr_model, best_thr_scan = trained_models[best_record["config_id"]]

    return results, best_record, best_thr_scan, prep_model, best_lr_model, weight_info


def run_h4_experiment(input_path, output_dir):
    """Exécute la phase H4 complète sur HDFS isolé sans jamais évaluer sur Test."""
    spark = (
        SparkSession.builder.appName("ML-LR-v3-Experiment-H4")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    output_dir = output_dir.rstrip("/")

    try:
        print(f"Chargement Silver harmonisé : {input_path}", flush=True)
        silver_df = spark.read.parquet(input_path)

        print("Construction des features H3-B...", flush=True)
        raw_v2 = add_h3b_history_ratios(build_ml_examples_v2(silver_df))
        examples = add_h2_category_columns(apply_h1_numeric_transforms(raw_v2), silver_df).cache()

        # Split externe conservé à l'identique ; test_df N'EST PAS UTILISÉ en H4
        train_df, _unused_test_df = split_train_test_by_user(examples, train_ratio=0.8)
        train_fit_df, val_df = split_train_fit_val_by_user(train_df, train_fit_ratio=0.8, seed="h4_val")
        train_fit_df = train_fit_df.cache()
        val_df = val_df.cache()

        print(
            f"Split interne Train -> Train-Fit : {train_fit_df.count()} | Validation : {val_df.count()} (Test ignoré en H4)",
            flush=True,
        )

        results, best_rec, best_thr_scan, prep_model, best_lr_model, weight_info = run_h4_tuning(
            train_fit_df, val_df
        )

        sorted_results = sorted(results, key=lambda r: r["pr_auc"], reverse=True)

        print("\n" + "=" * 100)
        print("            RÉSULTATS DES 18 CONFIGURATIONS H4 SUR VALIDATION (TRIÉ PAR PR-AUC)")
        print("=" * 100)
        results_df = spark.createDataFrame(sorted_results)
        results_df.select(
            "config_id", "use_weighting", "regParam", "elasticNetParam",
            "pr_auc", "roc_auc", "brier_score",
            "f1_at_050", "best_val_threshold", "best_val_f1",
            "prec_at_best_f1", "rec_at_best_f1", "lift_at_best_f1",
        ).show(18, truncate=False)

        selection_summary = {
            "selected_config": best_rec,
            "weight_info_train_fit": weight_info,
            "selection_rule_stage_1": "Maximisation PR-AUC sur Validation (indépendant du seuil)",
            "selection_rule_stage_2": "Maximisation F1 sur Validation pour le seuil opérationnel",
            "test_set_used": False,
        }

        print(f"\nSauvegarde des artefacts H4 vers {output_dir}...", flush=True)
        results_df.write.mode("overwrite").parquet(f"{output_dir}/results_18_configs")
        spark.createDataFrame(best_thr_scan).write.mode("overwrite").parquet(f"{output_dir}/threshold_scan_best")
        spark.createDataFrame([{"selection_json": json.dumps(selection_summary, indent=2, default=str)}]).write.mode("overwrite").parquet(f"{output_dir}/selected_config")
        prep_model.write().overwrite().save(f"{output_dir}/preprocessing_model")
        best_lr_model.write().overwrite().save(f"{output_dir}/best_lr_model")

        print("[OK] Expérience H4 terminée avec succès (aucune utilisation du Test set).", flush=True)
    finally:
        spark.stop()


# ---------------------------------------------------------------------------
# Phase H5 — Évaluation finale comparative sur Test indépendant
# ---------------------------------------------------------------------------

H5_MODELS_SPEC = [
    {
        "model_id": "h3b_ref",
        "model_name": "H3B_Reference (w=True, reg=0.01, en=0.0)",
        "use_weighting": True,
        "regParam": 0.01,
        "elasticNetParam": 0.0,
        "op_threshold": 0.55,
    },
    {
        "model_id": "cfg14",
        "model_name": "cfg_14_Principal (w=False, reg=0.01, en=0.5)",
        "use_weighting": False,
        "regParam": 0.01,
        "elasticNetParam": 0.5,
        "op_threshold": 0.075,
    },
    {
        "model_id": "cfg10",
        "model_name": "cfg_10_Complementaire (w=False, reg=0.001, en=0.0)",
        "use_weighting": False,
        "regParam": 0.001,
        "elasticNetParam": 0.0,
        "op_threshold": 0.075,
    },
]


def verify_h5_data_contract(
    train_df,
    test_df,
    expected_train=38250,
    expected_test=9410,
    expected_test_pos=619,
):
    """Vérifie le contrat strict des données Train/Test avant l'évaluation finale H5."""
    n_train = train_df.count()
    n_test = test_df.count()
    n_test_pos = test_df.filter(F.col("label") == 1.0).count()
    overlap = (
        train_df.select("user_id")
        .distinct()
        .join(test_df.select("user_id").distinct(), on="user_id", how="inner")
        .count()
    )

    stats = {
        "train_size": int(n_train),
        "test_size": int(n_test),
        "test_positives": int(n_test_pos),
        "user_overlap": int(overlap),
    }
    if overlap != 0:
        raise ValueError(f"Contrat H5 violé : {overlap} utilisateurs communs entre Train et Test.")
    if expected_train is not None and n_train != expected_train:
        raise ValueError(f"Contrat H5 violé : Train={n_train} != attendu {expected_train}.")
    if expected_test is not None and n_test != expected_test:
        raise ValueError(f"Contrat H5 violé : Test={n_test} != attendu {expected_test}.")
    if expected_test_pos is not None and n_test_pos != expected_test_pos:
        raise ValueError(f"Contrat H5 violé : Test positifs={n_test_pos} != attendu {expected_test_pos}.")
    return stats


def run_h5_evaluation(train_df, test_df, models_spec=None, input_path="", max_iter=50):
    """Réentraîne les 3 modèles sur Train complet et les évalue une seule fois sur Test."""
    if models_spec is None:
        models_spec = H5_MODELS_SPEC

    weighted_train, weight_info = compute_class_weights_on_train(train_df)
    prep_model = fit_h3b_preprocessing(weighted_train, H4_NUMERIC_COLS)

    train_vec = prep_model.transform(weighted_train).select("label", "weight", "features").cache()
    test_vec = prep_model.transform(test_df).select("user_id", "user_session", "label", "features").cache()

    n_train = train_vec.count()
    n_test = test_vec.count()
    num_features = int(train_vec.select("features").first()["features"].size)

    eval_roc = BinaryClassificationEvaluator(metricName="areaUnderROC", rawPredictionCol="rawPrediction", labelCol="label")
    eval_pr = BinaryClassificationEvaluator(metricName="areaUnderPR", rawPredictionCol="rawPrediction", labelCol="label")

    comparison_rows = []
    trained_models = {}

    for spec in models_spec:
        lr = LogisticRegression(
            featuresCol="features",
            labelCol="label",
            maxIter=max_iter,
            regParam=float(spec["regParam"]),
            elasticNetParam=float(spec["elasticNetParam"]),
        )
        if spec["use_weighting"]:
            lr = lr.setWeightCol("weight")

        start_t = time.time()
        print(f"Réentraînement H5 : {spec['model_name']} sur {n_train} sessions...", flush=True)
        lr_model = lr.fit(train_vec)
        train_sec = round(time.time() - start_t, 2)

        print(f"Évaluation unique sur Test : {spec['model_name']}...", flush=True)
        test_preds = lr_model.transform(test_vec).cache()
        roc_auc = float(eval_roc.evaluate(test_preds))
        pr_auc = float(eval_pr.evaluate(test_preds))

        op_thr = float(spec["op_threshold"])
        fixed_thresholds = sorted({0.5, op_thr})
        thr_rows, cal = evaluate_thresholds_and_calibration(test_preds, thresholds=fixed_thresholds)
        test_preds.unpersist()

        row_05 = next(r for r in thr_rows if abs(r["threshold"] - 0.5) < 1e-6)
        row_op = next(r for r in thr_rows if abs(r["threshold"] - op_thr) < 1e-6)

        rec = {
            "model_id": spec["model_id"],
            "model_name": spec["model_name"],
            "use_weighting": bool(spec["use_weighting"]),
            "regParam": float(spec["regParam"]),
            "elasticNetParam": float(spec["elasticNetParam"]),
            "num_features": num_features,
            "train_size": int(n_train),
            "test_size": int(n_test),
            "test_positives": cal["val_positives"],
            "test_base_rate": cal["val_base_rate"],
            "roc_auc": round(roc_auc, 5),
            "pr_auc": round(pr_auc, 5),
            "brier_score": cal["brier_score"],
            "mean_pred_prob": cal["mean_pred_prob"],
            # Seuil historique 0.50
            "thr_050": 0.5,
            "prec_050": row_05["precision"],
            "rec_050": row_05["recall"],
            "f1_050": row_05["f1"],
            "acc_050": row_05["accuracy"],
            "lift_050": row_05["lift"],
            "tp_050": row_05["tp"],
            "fp_050": row_05["fp"],
            "fn_050": row_05["fn"],
            "tn_050": row_05["tn"],
            # Seuil opérationnel fixé par H4 (sans jamais regarder Test)
            "op_threshold": op_thr,
            "prec_op": row_op["precision"],
            "rec_op": row_op["recall"],
            "f1_op": row_op["f1"],
            "acc_op": row_op["accuracy"],
            "lift_op": row_op["lift"],
            "tp_op": row_op["tp"],
            "fp_op": row_op["fp"],
            "fn_op": row_op["fn"],
            "tn_op": row_op["tn"],
            "training_time_sec": train_sec,
            "input_path": input_path,
        }
        comparison_rows.append(rec)
        trained_models[spec["model_id"]] = lr_model

    train_vec.unpersist()
    test_vec.unpersist()

    return comparison_rows, prep_model, trained_models, weight_info


def run_h5_experiment(input_path, output_dir):
    """Exécute la phase H5 complète sur Test indépendant avec persistance HDFS isolée."""
    spark = (
        SparkSession.builder.appName("ML-LR-v3-Experiment-H5")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    output_dir = output_dir.rstrip("/")

    try:
        print(f"Chargement Silver harmonisé : {input_path}", flush=True)
        silver_df = spark.read.parquet(input_path)

        print("Construction des exemples et features H3-B...", flush=True)
        raw_v2 = add_h3b_history_ratios(build_ml_examples_v2(silver_df))
        examples = add_h2_category_columns(apply_h1_numeric_transforms(raw_v2), silver_df).cache()

        train_df, test_df = split_train_test_by_user(examples, train_ratio=0.8)
        train_df = train_df.cache()
        test_df = test_df.cache()

        print("Vérification du contrat de données H5...", flush=True)
        data_stats = verify_h5_data_contract(
            train_df, test_df, expected_train=38250, expected_test=9410, expected_test_pos=619
        )
        print(f"Contrat de données validé : {data_stats}", flush=True)

        rows, prep_model, trained_models, weight_info = run_h5_evaluation(
            train_df, test_df, models_spec=H5_MODELS_SPEC, input_path=input_path
        )

        comp_df = spark.createDataFrame(rows)

        print("\n" + "=" * 100)
        print("            RÉSULTATS FINAUX H5 SUR TEST INDÉPENDANT (9 410 SESSIONS, 619 POSITIFS)")
        print("=" * 100)
        comp_df.select(
            "model_id", "num_features", "roc_auc", "pr_auc", "brier_score",
            "f1_050", "op_threshold", "prec_op", "rec_op", "f1_op", "acc_op", "lift_op",
            "tp_op", "fp_op", "fn_op", "tn_op", "training_time_sec",
        ).show(truncate=False)

        lineage = {
            "phase": "H5 - Final Test Evaluation",
            "execution_timestamp_utc": datetime.now(timezone.utc).isoformat(),
            "input_path": input_path,
            "output_dir": output_dir,
            "data_contract": data_stats,
            "weight_info_full_train": weight_info,
            "models_spec": H5_MODELS_SPEC,
            "spark_version": spark.version,
        }

        print(f"Sauvegarde des artefacts H5 vers {output_dir}...", flush=True)
        prep_model.write().overwrite().save(f"{output_dir}/models/preprocessing_model")
        for m_id, m_obj in trained_models.items():
            m_obj.write().overwrite().save(f"{output_dir}/models/{m_id}")

        comp_df.write.mode("overwrite").parquet(f"{output_dir}/metrics_comparison")
        spark.createDataFrame([{"report_json": json.dumps(rows, indent=2, default=str)}]).write.mode("overwrite").parquet(f"{output_dir}/report")
        spark.createDataFrame([{"lineage_json": json.dumps(lineage, indent=2, default=str)}]).write.mode("overwrite").parquet(f"{output_dir}/lineage")

        print("[OK] Phase H5 terminée avec succès.", flush=True)
    finally:
        spark.stop()


def main():
    parser = argparse.ArgumentParser(description="Expériences LR v3 (H1, H2, H3-A, H3-B, H4, H5)")
    parser.add_argument("--experiment", choices=["h1", "h2", "h3a", "h3b", "h4", "h5"], default="h5")
    parser.add_argument("--input", required=True, help="Chemin HDFS Silver harmonisé")
    parser.add_argument("--output-dir", required=True, help="Chemin HDFS isolé de sortie")
    parser.add_argument("--v1-metrics", default="", help="Chemin HDFS métriques LR v1")
    parser.add_argument("--v2-metrics", default="", help="Chemin HDFS métriques LR v2")
    parser.add_argument("--h1-metrics", default="", help="Chemin HDFS métriques LR v3 H1")
    parser.add_argument("--h2-metrics", default="", help="Chemin HDFS métriques LR v3 H2")
    parser.add_argument("--h3a-metrics", default="", help="Chemin HDFS métriques LR v3 H3-A")
    args = parser.parse_args()

    if args.experiment == "h4":
        run_h4_experiment(args.input, args.output_dir)
        return
    if args.experiment == "h5":
        run_h5_experiment(args.input, args.output_dir)
        return

    baselines = [
        ("LogisticRegression_v1 (Baseline)", 5, args.v1_metrics),
        ("LogisticRegression_v2", 11, args.v2_metrics),
        ("LogisticRegression_v3_H1", 11, args.h1_metrics),
        ("LogisticRegression_v3_H2", 83, args.h2_metrics),
        ("LogisticRegression_v3_H3A", 84, args.h3a_metrics),
    ]
    run_experiment(args.experiment, args.input, args.output_dir, baselines)


if __name__ == "__main__":
    main()
