"""Job de Machine Learning - Early Purchase Prediction v2 sur Apache Spark MLlib.

Phase G : Feature engineering enrichi (G2), Entraînement LR v2 (G4), GBTClassifier (G5),
et Comparaison rigoureuse (G6) sur espace HDFS isolé.

Features du modèle v2 (11 features) :
  - Features de contexte immédiat (héritées de v1) :
      * price
      * is_cart
      * known_category
      * known_brand
  - Encodage cyclique de l'heure :
      * hour_sin = sin(2 * pi * hour / 24)
      * hour_cos = cos(2 * pi * hour / 24)
  - Features d'historique utilisateur (calculées STRICTEMENT sur sessions passées terminées avant T0) :
      * user_past_purchases : nombre d'achats antérieurs
      * user_past_carts     : nombre d'ajouts au panier antérieurs
      * user_past_events    : nombre total d'événements antérieurs
      * is_returning_user   : 1.0 si user_past_events > 0, 0.0 sinon
      * log_seconds_since_last_event : ln(1 + delta_t_secondes) depuis fin de dernière session terminée (-1.0 si nouvel user).
"""
import argparse
import json
import math
import time
from datetime import datetime, timezone

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType
from pyspark.ml import Pipeline
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.classification import LogisticRegression, GBTClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator

FEATURES_V2 = [
    "price",
    "is_cart",
    "known_category",
    "known_brand",
    "hour_sin",
    "hour_cos",
    "user_past_purchases",
    "user_past_carts",
    "user_past_events",
    "is_returning_user",
    "log_seconds_since_last_event",
]


def _div(a, b):
    return float(a / b) if b else 0.0


def build_ml_examples_v2(events_df):
    """Construit les exemples d'apprentissage v2 avec historique anti-leakage.

    Paramètres :
        events_df : DataFrame Spark respectant le schéma Silver harmonisé.

    Retourne :
        DataFrame Spark avec user_id, user_session, label, et les 11 features v2.
    """
    # 1. Ordonnancement strict dans chaque session pour isoler T0 et le label
    w_session = Window.partitionBy("user_id", "user_session").orderBy(
        "event_time", "kafka_partition", "kafka_offset"
    )
    ranked_session = events_df.withColumn("rn", F.row_number().over(w_session))

    # Cible : Présence d'un achat après le premier événement dans la session courante
    labels = ranked_session.groupBy("user_id", "user_session").agg(
        F.max(
            F.when(
                (F.col("rn") > 1) & (F.col("event_type") == "purchase"),
                1.0,
            ).otherwise(0.0)
        ).alias("label")
    )

    # Premier événement éligible (view ou cart) servant de point de décision T0
    first_events = (
        ranked_session.filter(
            (F.col("rn") == 1) & F.col("event_type").isin("view", "cart")
        )
        .select(
            "user_id",
            "user_session",
            F.col("event_time").alias("t0_time"),
            F.col("kafka_partition").alias("t0_partition"),
            F.col("kafka_offset").alias("t0_offset"),
            "price",
            (F.col("event_type") == "cart").cast("double").alias("is_cart"),
            F.col("category_code").isNotNull().cast("double").alias("known_category"),
            F.col("brand").isNotNull().cast("double").alias("known_brand"),
            F.hour("event_time").cast("double").alias("hour_raw"),
        )
        .join(labels, on=["user_id", "user_session"], how="inner")
    )

    # 2. Agrégation des sessions par utilisateur pour calculer leur fin exacte
    session_summaries = events_df.groupBy("user_id", "user_session").agg(
        F.min("event_time").alias("session_start"),
        F.max("event_time").alias("session_end"),
        F.sum(
            F.when(F.col("event_type") == "purchase", 1).otherwise(0)
        ).alias("session_purchases"),
        F.sum(
            F.when(F.col("event_type") == "cart", 1).otherwise(0)
        ).alias("session_carts"),
        F.count("*").alias("session_events"),
    )

    hist_sessions = session_summaries.select(
        F.col("user_id").alias("h_user_id"),
        F.col("user_session").alias("h_session_id"),
        F.col("session_end").alias("h_session_end"),
        F.col("session_purchases").alias("h_purchases"),
        F.col("session_carts").alias("h_carts"),
        F.col("session_events").alias("h_events"),
    )

    # 3. Jointure anti-leakage : Sessions passées STRICTEMENT terminées avant T0
    join_cond = (
        (first_events["user_id"] == hist_sessions["h_user_id"])
        & (first_events["user_session"] != hist_sessions["h_session_id"])
        & (hist_sessions["h_session_end"] < first_events["t0_time"])
    )

    joined_history = first_events.join(hist_sessions, on=join_cond, how="left")

    user_history = joined_history.groupBy("user_id", "user_session").agg(
        F.coalesce(F.sum("h_purchases"), F.lit(0)).cast("double").alias("user_past_purchases"),
        F.coalesce(F.sum("h_carts"), F.lit(0)).cast("double").alias("user_past_carts"),
        F.coalesce(F.sum("h_events"), F.lit(0)).cast("double").alias("user_past_events"),
        F.max("h_session_end").alias("last_completed_session_end"),
    )

    # 4. Assemblage final des features v2 (cycliques + récence + historique)
    two_pi = 2.0 * math.pi

    examples_v2 = (
        first_events.join(user_history, on=["user_id", "user_session"], how="inner")
        .withColumn(
            "hour_sin",
            F.sin(F.col("hour_raw") * (two_pi / 24.0)).cast("double"),
        )
        .withColumn(
            "hour_cos",
            F.cos(F.col("hour_raw") * (two_pi / 24.0)).cast("double"),
        )
        .withColumn(
            "is_returning_user",
            F.when(F.col("user_past_events") > 0.0, 1.0).otherwise(0.0),
        )
        .withColumn(
            "log_seconds_since_last_event",
            F.when(
                F.col("last_completed_session_end").isNotNull(),
                F.log(
                    F.lit(1.0)
                    + (
                        F.unix_timestamp("t0_time")
                        - F.unix_timestamp("last_completed_session_end")
                    ).cast("double")
                ),
            ).otherwise(F.lit(-1.0)),
        )
        .select(
            "user_id",
            "user_session",
            "label",
            "price",
            "is_cart",
            "known_category",
            "known_brand",
            "hour_sin",
            "hour_cos",
            "user_past_purchases",
            "user_past_carts",
            "user_past_events",
            "is_returning_user",
            "log_seconds_since_last_event",
        )
    )

    return examples_v2


def split_train_test_by_user(df, train_ratio=0.8):
    """Sépare les données en train et test de façon déterministe au niveau user_id."""
    threshold = int(train_ratio * 10)
    bucket = F.pmod(F.xxhash64("user_id"), F.lit(10))
    train_df = df.filter(bucket < threshold)
    test_df = df.filter(bucket >= threshold)
    return train_df, test_df


def compute_metrics(predictions_df, model_name, training_time_sec, train_size, test_size, input_path):
    """Calcule toutes les métriques de performance et matrice de confusion."""
    cm = {
        (float(r["label"]), float(r["prediction"])): r["count"]
        for r in predictions_df.groupBy("label", "prediction").count().collect()
    }
    tn = cm.get((0.0, 0.0), 0)
    fp = cm.get((0.0, 1.0), 0)
    fn = cm.get((1.0, 0.0), 0)
    tp = cm.get((1.0, 1.0), 0)

    precision = _div(tp, tp + fp)
    recall = _div(tp, tp + fn)
    f1 = _div(2.0 * precision * recall, precision + recall)
    accuracy = _div(tp + tn, tp + tn + fp + fn)

    eval_roc = BinaryClassificationEvaluator(metricName="areaUnderROC").evaluate(predictions_df)
    eval_pr = BinaryClassificationEvaluator(metricName="areaUnderPR").evaluate(predictions_df)

    test_positives = tp + fn
    base_rate = _div(test_positives, test_size)
    lift = _div(precision, base_rate) if base_rate > 0 else 0.0

    return {
        "model_name": model_name,
        "training_date": datetime.now(timezone.utc).isoformat(),
        "input_path": input_path,
        "num_features": len(FEATURES_V2),
        "train_size": int(train_size),
        "test_size": int(test_size),
        "test_positives": int(test_positives),
        "tp": int(tp),
        "tn": int(tn),
        "fp": int(fp),
        "fn": int(fn),
        "accuracy": float(accuracy),
        "precision_purchase": float(precision),
        "recall_purchase": float(recall),
        "f1_purchase": float(f1),
        "lift": float(lift),
        "roc_auc": float(eval_roc),
        "pr_auc": float(eval_pr),
        "training_time_sec": round(float(training_time_sec), 2),
    }


def train_logistic_regression_v2(train_df, test_df, input_path=""):
    """G4 — Entraîne Logistic Regression v2 avec les 11 features et pondération des classes."""
    train_counts = {float(r["label"]): r["count"] for r in train_df.groupBy("label").count().collect()}
    n_train = sum(train_counts.values())
    n_test = test_df.count()

    weighted_train = train_df.withColumn(
        "weight",
        F.when(F.col("label") == 1.0, n_train / (2.0 * train_counts[1.0]))
        .otherwise(n_train / (2.0 * train_counts[0.0])),
    )

    assembler = VectorAssembler(inputCols=FEATURES_V2, outputCol="features_raw")
    scaler = StandardScaler(inputCol="features_raw", outputCol="features", withStd=True, withMean=False)
    lr = LogisticRegression(featuresCol="features", labelCol="label", weightCol="weight", maxIter=50, regParam=0.01)

    pipeline = Pipeline(stages=[assembler, scaler, lr])

    start_t = time.time()
    print("Entraînement de Logistic Regression v2 (11 features)...", flush=True)
    fitted_model = pipeline.fit(weighted_train)
    training_time = time.time() - start_t

    print("Évaluation LR v2 sur le jeu de test...", flush=True)
    predictions = fitted_model.transform(test_df).cache()

    metrics = compute_metrics(
        predictions,
        model_name="LogisticRegression_v2",
        training_time_sec=training_time,
        train_size=n_train,
        test_size=n_test,
        input_path=input_path,
    )
    predictions_out = predictions.select("user_id", "user_session", "label", "prediction", "probability")
    return fitted_model, metrics, predictions_out


def train_gbt_v2(train_df, test_df, input_path=""):
    """G5 — Entraîne GBTClassifier avec les 11 features et hyperparamètres initiaux robustes."""
    train_counts = {float(r["label"]): r["count"] for r in train_df.groupBy("label").count().collect()}
    n_train = sum(train_counts.values())
    n_test = test_df.count()

    # Pondération des classes
    weighted_train = train_df.withColumn(
        "weight",
        F.when(F.col("label") == 1.0, n_train / (2.0 * train_counts[1.0]))
        .otherwise(n_train / (2.0 * train_counts[0.0])),
    )

    assembler = VectorAssembler(inputCols=FEATURES_V2, outputCol="features")
    gbt = GBTClassifier(
        featuresCol="features",
        labelCol="label",
        weightCol="weight",
        maxDepth=5,
        maxIter=20,
        seed=42,
    )

    pipeline = Pipeline(stages=[assembler, gbt])

    start_t = time.time()
    print("Entraînement de GBTClassifier (11 features, maxDepth=5, maxIter=20)...", flush=True)
    fitted_model = pipeline.fit(weighted_train)
    training_time = time.time() - start_t

    print("Évaluation GBT sur le jeu de test...", flush=True)
    predictions = fitted_model.transform(test_df).cache()

    metrics = compute_metrics(
        predictions,
        model_name="GBTClassifier_v2",
        training_time_sec=training_time,
        train_size=n_train,
        test_size=n_test,
        input_path=input_path,
    )
    predictions_out = predictions.select("user_id", "user_session", "label", "prediction", "probability")
    return fitted_model, metrics, predictions_out


def run_pipeline_v2(input_path, output_dir, baseline_metrics_path=""):
    """Exécute l'entraînement LR v2 et GBT, et génère la comparaison complète G6."""
    spark = (
        SparkSession.builder.appName("ML-v2-LR-and-GBT-Comparison")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    output_dir = output_dir.rstrip("/")
    lr_root = f"{output_dir}/lr_v2"
    gbt_root = f"{output_dir}/gbt"
    summary_root = f"{output_dir}/comparison_summary"

    try:
        print(f"Chargement des événements Silver depuis : {input_path}", flush=True)
        silver_df = spark.read.parquet(input_path)

        print("Construction des exemples v2 avec historique anti-leakage...", flush=True)
        examples = build_ml_examples_v2(silver_df).cache()
        total_examples = examples.count()
        print(f"Total sessions éligibles : {total_examples}", flush=True)

        print("Partitionnement train/test déterministe par user_id...", flush=True)
        train_df, test_df = split_train_test_by_user(examples, train_ratio=0.8)
        train_df = train_df.cache()
        test_df = test_df.cache()

        print(f"Taille Train : {train_df.count()} | Taille Test : {test_df.count()}", flush=True)

        # ---------------------------------------------------------------------
        # G4 — Entraînement Logistic Regression v2
        # ---------------------------------------------------------------------
        lr_model, lr_metrics, lr_preds = train_logistic_regression_v2(
            train_df, test_df, input_path=input_path
        )
        print(f"Sauvegarde LR v2 vers {lr_root}...", flush=True)
        lr_model.write().overwrite().save(f"{lr_root}/model")
        spark.createDataFrame([lr_metrics]).write.mode("overwrite").parquet(f"{lr_root}/metrics")
        lr_preds.write.mode("overwrite").parquet(f"{lr_root}/predictions")

        # ---------------------------------------------------------------------
        # G5 — Entraînement GBTClassifier
        # ---------------------------------------------------------------------
        gbt_model, gbt_metrics, gbt_preds = train_gbt_v2(
            train_df, test_df, input_path=input_path
        )
        print(f"Sauvegarde GBT vers {gbt_root}...", flush=True)
        gbt_model.write().overwrite().save(f"{gbt_root}/model")
        spark.createDataFrame([gbt_metrics]).write.mode("overwrite").parquet(f"{gbt_root}/metrics")
        gbt_preds.write.mode("overwrite").parquet(f"{gbt_root}/predictions")

        # ---------------------------------------------------------------------
        # G6 — Tableau comparatif (v1 vs LR v2 vs GBT)
        # ---------------------------------------------------------------------
        all_metrics = []
        if baseline_metrics_path:
            try:
                base_m = spark.read.parquet(baseline_metrics_path).collect()[0].asDict()
                base_dict = {
                    "model_name": "LogisticRegression_v1 (Baseline)",
                    "training_date": base_m.get("training_date"),
                    "input_path": base_m.get("input_path"),
                    "num_features": 5,
                    "train_size": base_m.get("train_size"),
                    "test_size": base_m.get("test_size"),
                    "test_positives": base_m.get("test_positives"),
                    "tp": base_m.get("tp"),
                    "tn": base_m.get("tn"),
                    "fp": base_m.get("fp"),
                    "fn": base_m.get("fn"),
                    "accuracy": base_m.get("accuracy"),
                    "precision_purchase": base_m.get("precision_purchase"),
                    "recall_purchase": base_m.get("recall_purchase"),
                    "f1_purchase": base_m.get("f1_purchase"),
                    "lift": _div(base_m.get("precision_purchase", 0), _div(base_m.get("test_positives", 0), base_m.get("test_size", 1))),
                    "roc_auc": base_m.get("roc_auc"),
                    "pr_auc": base_m.get("pr_auc"),
                    "training_time_sec": None,
                }
                all_metrics.append(base_dict)
            except Exception as e:
                print(f"[WARN] Impossible de charger la baseline v1 : {e}")

        all_metrics.append(lr_metrics)
        all_metrics.append(gbt_metrics)

        comparison_df = spark.createDataFrame(all_metrics)
        comparison_df.write.mode("overwrite").parquet(f"{summary_root}/metrics_comparison")

        report_json = json.dumps(all_metrics, indent=2, default=str)
        spark.createDataFrame([{"comparison_json": report_json}]).write.mode("overwrite").parquet(f"{summary_root}/report")

        print("\n" + "=" * 80)
        print("          TABLEAU COMPARATIF DES MODÈLES (TEST SET INDÉPENDANT)")
        print("=" * 80)
        comparison_df.select(
            "model_name", "num_features", "roc_auc", "pr_auc", "precision_purchase", "recall_purchase", "f1_purchase", "lift", "training_time_sec"
        ).show(truncate=False)

        print("[OK] Phase G4/G5/G6 terminée avec succès.", flush=True)

    finally:
        spark.stop()


def main():
    parser = argparse.ArgumentParser(description="Phase G - Entraînement et Comparaison ML v2")
    parser.add_argument("--input", required=True, help="Chemin HDFS Silver harmonisé")
    parser.add_argument("--output-dir", required=True, help="Chemin HDFS de destination isolé")
    parser.add_argument("--baseline-metrics", default="", help="Chemin HDFS des métriques v1 pour comparaison")
    args = parser.parse_args()

    run_pipeline_v2(args.input, args.output_dir, args.baseline_metrics)


if __name__ == "__main__":
    main()
