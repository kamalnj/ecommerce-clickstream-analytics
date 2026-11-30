"""Job de Machine Learning - Early Purchase Prediction sur Apache Spark MLlib.

Ce job entraîne un modèle de classification binaire (Logistic Regression) pour prédire,
dès la première interaction non-achat d'une session utilisateur, si la session aboutira
à un achat (Purchase) ultérieur.

Il consomme directement la couche Silver harmonisée (sans ré-exécuter de déduplication redondante),
construit les 5 features, partitionne par utilisateur (80/20 train/test), équilibre les classes
et exporte le modèle, les métriques tracées et les prédictions vers HDFS.
"""
import argparse
from datetime import datetime, timezone

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.ml import Pipeline
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator

FEATURES = ["price", "hour", "is_cart", "known_category", "known_brand"]


def build_ml_examples(events_df):
    """Extrait un exemple d'apprentissage par session éligible.

    Règles métier :
    - Ordonnancement strict dans chaque session par (event_time, kafka_partition, kafka_offset).
    - Exemple pris au premier événement (rn = 1) si et seulement si event_type IN ('view', 'cart').
    - Si le premier événement est un achat (purchase), la session est exclue.
    - Le label = 1.0 si au moins un achat survient après le premier événement (rn > 1), 0.0 sinon.
    """
    # Ordonnancement chronologique précis au sein de chaque session
    w = Window.partitionBy("user_id", "user_session").orderBy(
        "event_time", "kafka_partition", "kafka_offset"
    )
    ranked = events_df.withColumn("rn", F.row_number().over(w))

    # Cible : présence d'un achat après le premier événement
    labels = ranked.groupBy("user_id", "user_session").agg(
        F.max(
            F.when((F.col("rn") > 1) & (F.col("event_type") == "purchase"), 1.0).otherwise(0.0)
        ).alias("label")
    )

    # Filtrer uniquement sur le 1er événement éligible (view ou cart)
    first_events = ranked.filter(
        (F.col("rn") == 1) & F.col("event_type").isin("view", "cart")
    )

    examples = (
        first_events.join(labels, on=["user_id", "user_session"], how="inner")
        .select(
            "user_id",
            "user_session",
            "label",
            "price",
            F.hour("event_time").cast("double").alias("hour"),
            (F.col("event_type") == "cart").cast("double").alias("is_cart"),
            F.col("category_code").isNotNull().cast("double").alias("known_category"),
            F.col("brand").isNotNull().cast("double").alias("known_brand"),
        )
    )
    return examples


def split_train_test_by_user(df, train_ratio=0.8):
    """Sépare les données en train et test de façon déterministe au niveau user_id.

    Garantit zéro fuite de données inter-utilisateurs (aucun user_id partagé entre train et test).
    """
    threshold = int(train_ratio * 10)
    bucket = F.pmod(F.xxhash64("user_id"), F.lit(10))
    train_df = df.filter(bucket < threshold)
    test_df = df.filter(bucket >= threshold)
    return train_df, test_df


def train_logistic_regression(train_df, test_df, model_version="v1.0", input_path=""):
    """Entraîne le modèle LogisticRegression avec StandardScaler et pondération des classes.

    Retourne :
      - fitted_model : PipelineModel entraîné
      - metrics_df : DataFrame (1 ligne) avec traçabilité et scores d'évaluation
      - predictions_df : DataFrame des prédictions sur le test set
    """
    # 1. Comptage des classes pour le pondérateur de coût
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

    n_train = sum(train_counts.values())
    n_test = sum(test_counts.values())

    # Équilibrage des classes (poids inversement proportionnel à la fréquence)
    weighted_train = train_df.withColumn(
        "weight",
        F.when(F.col("label") == 1.0, n_train / (2.0 * train_counts[1.0]))
        .otherwise(n_train / (2.0 * train_counts[0.0])),
    )

    # 2. Pipeline Spark MLlib
    assembler = VectorAssembler(inputCols=FEATURES, outputCol="features_raw")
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

    print("Entraînement du modèle LogisticRegression...", flush=True)
    fitted_model = pipeline.fit(weighted_train)

    print("Évaluation sur le jeu de test...", flush=True)
    predictions = fitted_model.transform(test_df).cache()

    # 3. Matrice de confusion et métriques
    cm = {
        (float(r["label"]), float(r["prediction"])): r["count"]
        for r in predictions.groupBy("label", "prediction").count().collect()
    }
    tn = cm.get((0.0, 0.0), 0)
    fp = cm.get((0.0, 1.0), 0)
    fn = cm.get((1.0, 0.0), 0)
    tp = cm.get((1.0, 1.0), 0)

    div = lambda a, b: float(a / b) if b else 0.0
    precision = div(tp, tp + fp)
    recall = div(tp, tp + fn)
    f1 = div(2.0 * precision * recall, precision + recall)
    accuracy = div(tp + tn, tp + tn + fp + fn)

    eval_roc = BinaryClassificationEvaluator(metricName="areaUnderROC").evaluate(predictions)
    eval_pr = BinaryClassificationEvaluator(metricName="areaUnderPR").evaluate(predictions)

    spark = train_df.sparkSession
    training_timestamp = datetime.now(timezone.utc).isoformat()

    metrics_record = {
        "model_version": model_version,
        "training_date": training_timestamp,
        "input_path": input_path,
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
        "baseline_accuracy": div(test_counts[0.0], n_test),
        "baseline_pr_auc": div(test_counts[1.0], n_test),
        "roc_auc": float(eval_roc),
        "pr_auc": float(eval_pr),
    }

    metrics_df = spark.createDataFrame([metrics_record])
    predictions_out = predictions.select(
        "user_id", "user_session", "label", "prediction", F.col("probability")
    )
    return fitted_model, metrics_df, predictions_out


def run_pipeline(input_path, output_root, model_version="v1.0"):
    """Exécute l'intégralité du pipeline ML et sauvegarde les artefacts."""
    spark = (
        SparkSession.builder.appName("ML-EarlyPurchasePrediction")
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
        silver_df = spark.read.parquet(input_path)

        print("Construction des exemples d'apprentissage (early prediction)...", flush=True)
        examples = build_ml_examples(silver_df).cache()

        total_examples = examples.count()
        print(f"Total sessions éligibles : {total_examples}", flush=True)

        print("Séparation Train / Test déterministe par utilisateur...", flush=True)
        train_df, test_df = split_train_test_by_user(examples, train_ratio=0.8)
        train_df = train_df.cache()
        test_df = test_df.cache()

        print(f"Taille Train : {train_df.count()} | Taille Test : {test_df.count()}", flush=True)

        model, metrics_df, predictions_df = train_logistic_regression(
            train_df, test_df, model_version=model_version, input_path=input_path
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
        description="Phase E - Early Purchase Prediction sur Apache Spark MLlib"
    )
    parser.add_argument(
        "--input",
        required=True,
        help="Chemin HDFS/Parquet des événements Silver harmonisés",
    )
    parser.add_argument(
        "--output-root",
        required=True,
        help="Chemin racine HDFS de destination pour les artefacts ML",
    )
    parser.add_argument(
        "--model-version",
        default="v1.0",
        help="Identifiant de version du modèle (traçabilité)",
    )
    args = parser.parse_args()

    run_pipeline(args.input, args.output_root, args.model_version)


if __name__ == "__main__":
    main()
