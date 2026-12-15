"""Job de Machine Learning - Early Purchase Prediction (cfg10 + brand) sur Apache Spark MLlib.

Modèle retenu (Logistic Regression Spark MLlib) :
  - Point de décision T0 : premier événement éligible (view ou cart) de la session.
  - Cible (label) : 1.0 si un achat (purchase) survient ultérieurement (rn > 1) dans la session, 0.0 sinon.
  - Features numériques (13) :
      * Contexte immédiat : log1p(price), is_cart, known_category, known_brand
      * Encodage cyclique : hour_sin, hour_cos
      * Historique utilisateur (strictement sur sessions antérieures terminées avant T0) :
          log1p(user_past_purchases), log1p(user_past_carts), log1p(user_past_events),
          is_returning_user, log_seconds_since_last_event (0.0 si nouvel utilisateur),
          user_past_purchase_rate, user_past_cart_rate
  - Features catégorielles (3, ajustées strictement sur Train) :
      * cat_l1, cat_l2 (niveaux 1 et 2 de category_code, 'unknown' si absent)
      * brand_grouped (Top-50 marques sur Train, 'unknown' si null/vide, 'other' sinon)
  - Hyperparamètres LogisticRegression :
      * regParam=0.001, elasticNetParam=0.0 (L2), maxIter=50, sans pondération (probabilités calibrées)
      * Seuil opérationnel par défaut : 0.075
"""
import argparse
import math
import time
from datetime import datetime, timezone

from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import OneHotEncoder, StandardScaler, StringIndexer, VectorAssembler
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType

NUMERIC_FEATURES = [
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
    "user_past_purchase_rate",
    "user_past_cart_rate",
]

CATEGORICAL_FEATURES = ["cat_l1", "cat_l2", "brand_grouped"]


def _div(a, b):
    return float(a / b) if b else 0.0


def build_ml_examples(events_df):
    """Extrait un exemple d'apprentissage par session éligible avec historique anti-leakage.

    Garanties temporelles :
    - Ordonnancement strict dans chaque session par (event_time, kafka_partition, kafka_offset).
    - Exclusion des sessions commençant directement par un achat (purchase).
    - Exclusion intégrale de la session courante et des sessions chevauchées non terminées avant T0.
    """
    w_session = Window.partitionBy("user_id", "user_session").orderBy(
        "event_time", "kafka_partition", "kafka_offset"
    )
    ranked_session = events_df.withColumn("rn", F.row_number().over(w_session))

    labels = ranked_session.groupBy("user_id", "user_session").agg(
        F.max(
            F.when((F.col("rn") > 1) & (F.col("event_type") == "purchase"), 1.0).otherwise(0.0)
        ).alias("label")
    )

    first_events = (
        ranked_session.filter((F.col("rn") == 1) & F.col("event_type").isin("view", "cart"))
        .withColumn("_cat_parts", F.split(F.col("category_code"), r"\."))
        .withColumn(
            "cat_l1",
            F.when(
                F.col("category_code").isNull() | (F.trim(F.col("category_code")) == ""),
                F.lit("unknown"),
            ).otherwise(F.coalesce(F.col("_cat_parts").getItem(0), F.lit("unknown"))),
        )
        .withColumn(
            "cat_l2",
            F.when(
                F.col("category_code").isNull() | (F.trim(F.col("category_code")) == ""),
                F.lit("unknown"),
            ).otherwise(F.coalesce(F.col("_cat_parts").getItem(1), F.lit("unknown"))),
        )
        .withColumn(
            "brand_clean",
            F.when(
                F.col("brand").isNull() | (F.trim(F.col("brand")) == ""),
                F.lit("unknown"),
            ).otherwise(F.lower(F.trim(F.col("brand")))),
        )
        .select(
            "user_id",
            "user_session",
            F.col("event_time").alias("t0_time"),
            "price",
            (F.col("event_type") == "cart").cast("double").alias("is_cart"),
            F.col("category_code").isNotNull().cast("double").alias("known_category"),
            F.col("brand").isNotNull().cast("double").alias("known_brand"),
            F.hour("event_time").cast("double").alias("hour_raw"),
            "cat_l1",
            "cat_l2",
            "brand_clean",
        )
        .join(labels, on=["user_id", "user_session"], how="inner")
    )

    # Agrégation des sessions par utilisateur pour isoler uniquement les sessions terminées avant T0
    session_summaries = events_df.groupBy("user_id", "user_session").agg(
        F.max("event_time").alias("session_end"),
        F.sum(F.when(F.col("event_type") == "purchase", 1).otherwise(0)).alias("session_purchases"),
        F.sum(F.when(F.col("event_type") == "cart", 1).otherwise(0)).alias("session_carts"),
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

    join_cond = (
        (first_events["user_id"] == hist_sessions["h_user_id"])
        & (first_events["user_session"] != hist_sessions["h_session_id"])
        & (hist_sessions["h_session_end"] < first_events["t0_time"])
    )

    user_history = (
        first_events.join(hist_sessions, on=join_cond, how="left")
        .groupBy("user_id", "user_session")
        .agg(
            F.coalesce(F.sum("h_purchases"), F.lit(0)).cast("double").alias("raw_past_purchases"),
            F.coalesce(F.sum("h_carts"), F.lit(0)).cast("double").alias("raw_past_carts"),
            F.coalesce(F.sum("h_events"), F.lit(0)).cast("double").alias("raw_past_events"),
            F.max("h_session_end").alias("last_completed_session_end"),
        )
    )

    two_pi = 2.0 * math.pi

    examples = (
        first_events.join(user_history, on=["user_id", "user_session"], how="inner")
        .withColumn("price", F.log1p(F.greatest(F.col("price"), F.lit(0.0))))
        .withColumn("hour_sin", F.sin(F.col("hour_raw") * (two_pi / 24.0)).cast("double"))
        .withColumn("hour_cos", F.cos(F.col("hour_raw") * (two_pi / 24.0)).cast("double"))
        .withColumn(
            "is_returning_user",
            F.when(F.col("raw_past_events") > 0.0, 1.0).otherwise(0.0),
        )
        .withColumn(
            "log_seconds_since_last_event",
            F.when(
                F.col("last_completed_session_end").isNotNull(),
                F.log1p(
                    F.greatest(
                        (F.unix_timestamp("t0_time") - F.unix_timestamp("last_completed_session_end")).cast("double"),
                        F.lit(0.0),
                    )
                ),
            ).otherwise(F.lit(0.0)),
        )
        .withColumn(
            "user_past_purchase_rate",
            F.when(
                F.col("raw_past_events") > 0.0,
                F.col("raw_past_purchases") / F.col("raw_past_events"),
            ).otherwise(F.lit(0.0)),
        )
        .withColumn(
            "user_past_cart_rate",
            F.when(
                F.col("raw_past_events") > 0.0,
                F.col("raw_past_carts") / F.col("raw_past_events"),
            ).otherwise(F.lit(0.0)),
        )
        .withColumn("user_past_purchases", F.log1p(F.greatest(F.col("raw_past_purchases"), F.lit(0.0))))
        .withColumn("user_past_carts", F.log1p(F.greatest(F.col("raw_past_carts"), F.lit(0.0))))
        .withColumn("user_past_events", F.log1p(F.greatest(F.col("raw_past_events"), F.lit(0.0))))
        .select(
            "user_id",
            "user_session",
            "label",
            *NUMERIC_FEATURES,
            "cat_l1",
            "cat_l2",
            "brand_clean",
        )
    )
    return examples


def split_train_test_by_user(df, train_ratio=0.8):
    """Sépare les données en train et test de façon déterministe au niveau user_id (zéro fuite)."""
    threshold = int(train_ratio * 10)
    bucket = F.pmod(F.xxhash64("user_id"), F.lit(10))
    return df.filter(bucket < threshold), df.filter(bucket >= threshold)


def fit_top_n_brands_on_train(train_df, test_df, top_n=50):
    """Sélectionne les Top-N marques les plus fréquentes STRICTEMENT sur Train."""
    top_rows = (
        train_df.filter(F.col("brand_clean") != "unknown")
        .groupBy("brand_clean")
        .count()
        .orderBy(F.desc("count"), F.asc("brand_clean"))
        .limit(int(top_n))
        .collect()
    )
    top_brands = [r["brand_clean"] for r in top_rows]

    def _map_brand(df):
        return df.withColumn(
            "brand_grouped",
            F.when(F.col("brand_clean") == "unknown", F.lit("unknown"))
            .when(F.col("brand_clean").isin(top_brands), F.col("brand_clean"))
            .otherwise(F.lit("other")),
        )

    return _map_brand(train_df), _map_brand(test_df), top_brands


def train_logistic_regression(
    train_df,
    test_df,
    model_version="v3.0-cfg10-brand",
    input_path="",
    threshold=0.075,
    top_n_brands=50,
):
    """Entraîne le modèle LogisticRegression (cfg10 + brand) sans pondération et évalue sur test."""
    train_counts = {
        float(r["label"]): r["count"]
        for r in train_df.groupBy("label").count().collect()
    }
    test_counts = {
        float(r["label"]): r["count"]
        for r in test_df.groupBy("label").count().collect()
    }

    if set(train_counts.keys()) != {0.0, 1.0} or set(test_counts.keys()) != {0.0, 1.0}:
        raise ValueError(
            f"Les deux classes (0.0 et 1.0) doivent être présentes dans train ({train_counts}) et test ({test_counts})."
        )

    train_b, test_b, top_brands = fit_top_n_brands_on_train(train_df, test_df, top_n=top_n_brands)

    num_assembler = VectorAssembler(inputCols=NUMERIC_FEATURES, outputCol="num_features_raw")
    num_scaler = StandardScaler(
        inputCol="num_features_raw", outputCol="num_features_scaled", withStd=True, withMean=False
    )
    cat_indexer = StringIndexer(
        inputCols=CATEGORICAL_FEATURES,
        outputCols=[f"{c}_idx" for c in CATEGORICAL_FEATURES],
        handleInvalid="keep",
    )
    cat_encoder = OneHotEncoder(
        inputCols=[f"{c}_idx" for c in CATEGORICAL_FEATURES],
        outputCols=[f"{c}_ohe" for c in CATEGORICAL_FEATURES],
        handleInvalid="keep",
    )
    final_assembler = VectorAssembler(
        inputCols=["num_features_scaled"] + [f"{c}_ohe" for c in CATEGORICAL_FEATURES],
        outputCol="features",
    )
    lr = LogisticRegression(
        featuresCol="features",
        labelCol="label",
        maxIter=50,
        regParam=0.001,
        elasticNetParam=0.0,
        threshold=float(threshold),
    )
    pipeline = Pipeline(
        stages=[num_assembler, num_scaler, cat_indexer, cat_encoder, final_assembler, lr]
    )

    print("Entraînement du modèle LogisticRegression (cfg10 + brand)...", flush=True)
    t_start = time.time()
    fitted_model = pipeline.fit(train_b)
    training_time_sec = round(time.time() - t_start, 2)

    print("Évaluation sur le jeu de test...", flush=True)
    predictions = fitted_model.transform(test_b).cache()

    n_train = sum(train_counts.values())
    n_test = sum(test_counts.values())
    num_features = int(predictions.select("features").first()["features"].size)

    cm = {
        (float(r["label"]), float(r["prediction"])): r["count"]
        for r in predictions.groupBy("label", "prediction").count().collect()
    }
    tn = cm.get((0.0, 0.0), 0)
    fp = cm.get((0.0, 1.0), 0)
    fn = cm.get((1.0, 0.0), 0)
    tp = cm.get((1.0, 1.0), 0)

    precision = _div(tp, tp + fp)
    recall = _div(tp, tp + fn)
    f1 = _div(2.0 * precision * recall, precision + recall)
    accuracy = _div(tp + tn, n_test)
    base_rate = _div(test_counts[1.0], n_test)
    lift = _div(precision, base_rate)

    eval_roc = BinaryClassificationEvaluator(metricName="areaUnderROC").evaluate(predictions)
    eval_pr = BinaryClassificationEvaluator(metricName="areaUnderPR").evaluate(predictions)

    get_p1 = F.udf(lambda v: float(v[1]) if v is not None else 0.0, DoubleType())
    brier_row = (
        predictions.withColumn("p1", get_p1(F.col("probability")))
        .agg(
            F.avg(F.pow(F.col("p1") - F.col("label"), 2)).alias("brier_score"),
            F.avg("p1").alias("mean_pred_prob"),
        )
        .collect()[0]
    )

    spark = train_df.sparkSession
    metrics_record = {
        "model_version": model_version,
        "training_date": datetime.now(timezone.utc).isoformat(),
        "input_path": input_path,
        "num_features": int(num_features),
        "top_n_brands": int(len(top_brands)),
        "threshold": float(threshold),
        "train_size": int(n_train),
        "test_size": int(n_test),
        "test_positives": int(test_counts[1.0]),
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
        "brier_score": float(brier_row["brier_score"] or 0.0),
        "mean_pred_prob": float(brier_row["mean_pred_prob"] or 0.0),
        "baseline_accuracy": _div(test_counts[0.0], n_test),
        "baseline_pr_auc": float(base_rate),
        "training_time_sec": float(training_time_sec),
    }

    metrics_df = spark.createDataFrame([metrics_record])
    predictions_out = predictions.select(
        "user_id", "user_session", "label", "prediction", F.col("probability")
    )
    return fitted_model, metrics_df, predictions_out


def run_pipeline(
    input_path,
    output_root,
    model_version="v3.0-cfg10-brand",
    threshold=0.075,
    top_n_brands=50,
):
    """Exécute l'intégralité du pipeline ML et sauvegarde les artefacts."""
    spark = (
        SparkSession.builder.appName("ML-EarlyPurchasePrediction")
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    output_root = output_root.rstrip("/")
    model_path = f"{output_root}/model"
    metrics_path = f"{output_root}/metrics"
    pred_path = f"{output_root}/predictions"

    try:
        print(f"Chargement des événements depuis : {input_path}", flush=True)
        silver_df = spark.read.format("hudi").load(input_path)

        print("Construction des exemples d'apprentissage (cfg10 + brand)...", flush=True)
        examples = build_ml_examples(silver_df).cache()

        total_examples = examples.count()
        print(f"Total sessions éligibles : {total_examples}", flush=True)

        print("Séparation Train / Test déterministe par utilisateur...", flush=True)
        train_df, test_df = split_train_test_by_user(examples, train_ratio=0.8)
        train_df = train_df.cache()
        test_df = test_df.cache()

        print(f"Taille Train : {train_df.count()} | Taille Test : {test_df.count()}", flush=True)

        model, metrics_df, predictions_df = train_logistic_regression(
            train_df,
            test_df,
            model_version=model_version,
            input_path=input_path,
            threshold=threshold,
            top_n_brands=top_n_brands,
        )

        print(f"Sauvegarde du modèle ML Pipeline dans : {model_path}", flush=True)
        model.write().overwrite().save(model_path)

        print(f"Sauvegarde des métriques tracées dans : {metrics_path}", flush=True)
        metrics_df.write.mode("overwrite").parquet(metrics_path)

        print(f"Sauvegarde des prédictions de test dans : {pred_path}", flush=True)
        predictions_df.write.mode("overwrite").parquet(pred_path)

        print("\n=== RESUME DES METRIQUES ENTRAINEES ===")
        metrics_df.show(vertical=True, truncate=False)
        print("[OK] Pipeline ML terminé avec succès.", flush=True)

    finally:
        spark.stop()


def main():
    parser = argparse.ArgumentParser(
        description="Early Purchase Prediction (cfg10 + brand) sur Apache Spark MLlib"
    )
    parser.add_argument(
        "--input",
        required=True,
        help="Chemin de la table Apache Hudi Silver (événements nettoyés)",
    )
    parser.add_argument(
        "--output-root",
        required=True,
        help="Chemin racine HDFS de destination pour les artefacts ML",
    )
    parser.add_argument(
        "--model-version",
        default="v3.0-cfg10-brand",
        help="Identifiant de version du modèle (traçabilité)",
    )
    parser.add_argument(
        "--threshold",
        type=float,
        default=0.075,
        help="Seuil opérationnel de décision (défaut: 0.075)",
    )
    parser.add_argument(
        "--top-n-brands",
        type=int,
        default=50,
        help="Nombre de marques principales conservées sur Train (défaut: 50)",
    )
    args = parser.parse_args()

    run_pipeline(
        args.input,
        args.output_root,
        model_version=args.model_version,
        threshold=args.threshold,
        top_n_brands=args.top_n_brands,
    )


if __name__ == "__main__":
    main()
