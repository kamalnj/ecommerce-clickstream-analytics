"""Expérimentation isolée : cfg10 (H5) vs cfg10 + brand (Top-N marques sans fuite).

Ce script ne modifie aucun fichier existant de ML v1, v2 ou H1-H5, ni Silver/Gold/HDFS H5.
Il compare côte à côte sur le même dataset (38 250 Train / 9 410 Test, 619 positifs) :
  1. cfg10 (référence H5) : 85 dimensions (H3B), use_weighting=False, regParam=0.001, elasticNetParam=0.0, seuil=0.075
  2. cfg10 + brand : H3B + OneHot(Top-N marques sur Train, 'unknown' si null/vide, 'other' sinon), mêmes hyperparamètres et seuil=0.075
"""
import argparse
import json
import sys
import time
from pathlib import Path

from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import OneHotEncoder, StandardScaler, StringIndexer, VectorAssembler
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parent))

from ml_lr_v3_experiments import (
    H4_NUMERIC_COLS,
    add_h2_category_columns,
    add_h3b_history_ratios,
    apply_h1_numeric_transforms,
    evaluate_thresholds_and_calibration,
    verify_h5_data_contract,
)
from ml_purchase_prediction_v2 import build_ml_examples_v2, split_train_test_by_user


def add_brand_column(examples_df, events_df):
    """Extrait la colonne brand brute du 1er événement éligible (T0 : rn=1, view/cart).

    Les valeurs nulles ou vides sont normalisées en 'unknown'.
    """
    w_session = Window.partitionBy("user_id", "user_session").orderBy(
        "event_time", "kafka_partition", "kafka_offset"
    )
    first_brands = (
        events_df.withColumn("rn", F.row_number().over(w_session))
        .filter((F.col("rn") == 1) & F.col("event_type").isin("view", "cart"))
        .withColumn(
            "brand_clean",
            F.when(
                F.col("brand").isNull() | (F.trim(F.col("brand")) == ""),
                F.lit("unknown"),
            ).otherwise(F.lower(F.trim(F.col("brand")))),
        )
        .select("user_id", "user_session", "brand_clean")
    )
    return examples_df.join(first_brands, on=["user_id", "user_session"], how="inner")


def fit_top_n_brands_on_train(train_df, test_df, top_n=50):
    """Identifie les Top-N marques les plus fréquentes STRICTEMENT sur Train.

    - 'unknown' reste 'unknown'.
    - Les Top-N marques (hors 'unknown') sont conservées.
    - Toute autre marque (rare sur Train ou inconnue dans Test) devient 'other'.
    """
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


def _train_and_eval_cfg10(train_df, test_df, cat_cols, model_id, model_name, input_path="", op_threshold=0.075, max_iter=50):
    """Pipeline cfg10 (LogisticRegression regParam=0.001, elasticNetParam=0.0, use_weighting=False)."""
    num_assembler = VectorAssembler(inputCols=H4_NUMERIC_COLS, outputCol="num_features_raw")
    num_scaler = StandardScaler(
        inputCol="num_features_raw", outputCol="num_features_scaled", withStd=True, withMean=False
    )
    idx_cols = [f"{c}_idx" for c in cat_cols]
    ohe_cols = [f"{c}_ohe" for c in cat_cols]

    cat_indexer = StringIndexer(inputCols=cat_cols, outputCols=idx_cols, handleInvalid="keep")
    cat_encoder = OneHotEncoder(inputCols=idx_cols, outputCols=ohe_cols, handleInvalid="keep")
    final_assembler = VectorAssembler(
        inputCols=["num_features_scaled"] + ohe_cols,
        outputCol="features",
    )
    prep_pipeline = Pipeline(
        stages=[num_assembler, num_scaler, cat_indexer, cat_encoder, final_assembler]
    )

    prep_start = time.time()
    prep_model = prep_pipeline.fit(train_df)
    train_vec = prep_model.transform(train_df).select("label", "features").cache()
    test_vec = prep_model.transform(test_df).select("user_id", "user_session", "label", "features").cache()

    n_train = train_vec.count()
    n_test = test_vec.count()
    num_features = int(train_vec.select("features").first()["features"].size)

    lr = LogisticRegression(
        featuresCol="features",
        labelCol="label",
        maxIter=max_iter,
        regParam=0.001,
        elasticNetParam=0.0,
    )

    lr_start = time.time()
    lr_model = lr.fit(train_vec)
    lr_train_sec = round(time.time() - lr_start, 2)
    total_train_sec = round(time.time() - prep_start, 2)

    test_preds = lr_model.transform(test_vec).cache()
    eval_roc = BinaryClassificationEvaluator(metricName="areaUnderROC", rawPredictionCol="rawPrediction", labelCol="label")
    eval_pr = BinaryClassificationEvaluator(metricName="areaUnderPR", rawPredictionCol="rawPrediction", labelCol="label")

    roc_auc = float(eval_roc.evaluate(test_preds))
    pr_auc = float(eval_pr.evaluate(test_preds))

    thr_rows, cal = evaluate_thresholds_and_calibration(
        test_preds, thresholds=sorted({0.5, float(op_threshold)})
    )
    test_preds.unpersist()
    train_vec.unpersist()
    test_vec.unpersist()

    row_05 = next(r for r in thr_rows if abs(r["threshold"] - 0.5) < 1e-6)
    row_op = next(r for r in thr_rows if abs(r["threshold"] - float(op_threshold)) < 1e-6)

    metrics = {
        "model_id": model_id,
        "model_name": model_name,
        "num_features": num_features,
        "train_size": int(n_train),
        "test_size": int(n_test),
        "test_positives": cal["val_positives"],
        "roc_auc": round(roc_auc, 5),
        "pr_auc": round(pr_auc, 5),
        "brier_score": cal["brier_score"],
        "mean_pred_prob": cal["mean_pred_prob"],
        "op_threshold": float(op_threshold),
        "precision": row_op["precision"],
        "recall": row_op["recall"],
        "f1": row_op["f1"],
        "accuracy": row_op["accuracy"],
        "lift": row_op["lift"],
        "tp": row_op["tp"],
        "fp": row_op["fp"],
        "fn": row_op["fn"],
        "tn": row_op["tn"],
        "f1_at_050": row_05["f1"],
        "lr_training_time_sec": lr_train_sec,
        "total_pipeline_time_sec": total_train_sec,
        "input_path": input_path,
    }
    return metrics, prep_model, lr_model


def run_cfg10_brand_comparison(train_df, test_df, top_n=50, input_path="", max_iter=50):
    """Compare cfg10 (cat_l1, cat_l2) vs cfg10 + brand (cat_l1, cat_l2, brand_grouped)."""
    train_b, test_b, top_brands = fit_top_n_brands_on_train(train_df, test_df, top_n=top_n)
    train_b = train_b.cache()
    test_b = test_b.cache()

    m_base, prep_base, lr_base = _train_and_eval_cfg10(
        train_b, test_b,
        cat_cols=["cat_l1", "cat_l2"],
        model_id="cfg10",
        model_name="cfg10 (H3B, 85 dim)",
        input_path=input_path,
        op_threshold=0.075,
        max_iter=max_iter,
    )

    m_brand, prep_brand, lr_brand = _train_and_eval_cfg10(
        train_b, test_b,
        cat_cols=["cat_l1", "cat_l2", "brand_grouped"],
        model_id="cfg10_brand",
        model_name=f"cfg10 + brand (Top-{len(top_brands)} Train)",
        input_path=input_path,
        op_threshold=0.075,
        max_iter=max_iter,
    )

    train_b.unpersist()
    test_b.unpersist()
    return [m_base, m_brand], top_brands, (prep_base, lr_base), (prep_brand, lr_brand)


def main():
    parser = argparse.ArgumentParser(description="Expérience isolée cfg10 vs cfg10 + brand")
    parser.add_argument("--input", required=True, help="Chemin HDFS Silver harmonisé")
    parser.add_argument("--output-dir", required=True, help="Chemin HDFS isolé de sortie")
    parser.add_argument("--top-n", type=int, default=50, help="Nombre de marques principales retenues sur Train")
    args = parser.parse_args()

    spark = (
        SparkSession.builder.appName("ML-LR-v3-cfg10-vs-brand")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    output_dir = args.output_dir.rstrip("/")

    try:
        print(f"Chargement Silver harmonisé : {args.input}", flush=True)
        silver_df = spark.read.parquet(args.input)

        raw_v2 = add_h3b_history_ratios(build_ml_examples_v2(silver_df))
        examples = add_h2_category_columns(apply_h1_numeric_transforms(raw_v2), silver_df)
        examples = add_brand_column(examples, silver_df).cache()

        train_df, test_df = split_train_test_by_user(examples, train_ratio=0.8)
        train_df = train_df.cache()
        test_df = test_df.cache()

        data_stats = verify_h5_data_contract(
            train_df, test_df, expected_train=38250, expected_test=9410, expected_test_pos=619
        )
        print(f"Contrat de données validé : {data_stats}", flush=True)

        rows, top_brands, _, _ = run_cfg10_brand_comparison(
            train_df, test_df, top_n=args.top_n, input_path=args.input
        )

        comp_df = spark.createDataFrame(rows)
        print("\n" + "=" * 100)
        print("            COMPARAISON ISOLÉE : cfg10 vs cfg10 + brand (SEUIL OP = 0.075)")
        print("=" * 100)
        comp_df.select(
            "model_id", "num_features", "roc_auc", "pr_auc", "brier_score",
            "precision", "recall", "f1", "lift", "tp", "fp", "fn", "tn",
            "lr_training_time_sec", "total_pipeline_time_sec",
        ).show(truncate=False)

        comp_df.write.mode("overwrite").parquet(f"{output_dir}/metrics_comparison")
        spark.createDataFrame([{
            "report_json": json.dumps({"results": rows, "top_brands_count": len(top_brands), "top_brands": top_brands}, indent=2)
        }]).write.mode("overwrite").parquet(f"{output_dir}/report")
        print(f"[OK] Résultats sauvegardés dans {output_dir}", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
