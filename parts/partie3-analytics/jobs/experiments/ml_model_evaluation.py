"""Phase F - Évaluation approfondie du modèle Early Purchase Prediction.

Ce script charge les prédictions sauvegardées en Phase E et produit :
  1. Analyse de la calibration du modèle (distributions des scores)
  2. Courbe Precision-Recall à différents seuils (0.1 → 0.9)
  3. Courbe ROC résumée
  4. Seuil optimal (maximisant F1, puis Recall sous contrainte Precision >= 0.15)
  5. Métriques de fiabilité (stabilité inter-partitions)
  6. Rapport complet sauvegardé en JSON dans HDFS

Consomme :
  - Prédictions Parquet : {output_root}/predictions  (colonnes : user_id, user_session, label, prediction, probability)
  - Métriques Phase E   : {output_root}/metrics

Produit :
  - {output_root}/evaluation/threshold_analysis   (Parquet — une ligne par seuil)
  - {output_root}/evaluation/calibration_buckets  (Parquet — calibration par décile)
  - {output_root}/evaluation/report.json          (fichier JSON — rapport lisible)
"""
import argparse
import json
import math

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _div(a, b):
    return float(a / b) if b else 0.0


# UDF partagé : extrait P(label=1) depuis un DenseVector Spark ML
_prob_udf = F.udf(lambda v: float(v[1]) if v is not None else 0.0, DoubleType())


# ---------------------------------------------------------------------------
# 1. Analyse par seuil
# ---------------------------------------------------------------------------

def threshold_analysis(predictions_df, thresholds=None):
    """Calcule Precision, Recall, F1, Accuracy pour chaque seuil.

    Returns a list of dicts (one per threshold), sorted by threshold ascending.
    """
    if thresholds is None:
        thresholds = [round(t / 100.0, 2) for t in range(5, 96, 5)]  # 0.05 → 0.95

    # Extraire P(1) depuis le vecteur probability
    prob_df = predictions_df.withColumn(
        "prob_pos",
        F.udf(lambda v: float(v[1]) if v is not None else 0.0, DoubleType())(F.col("probability")),
    ).select("label", "prob_pos").cache()

    total = prob_df.count()
    real_positives = prob_df.filter(F.col("label") == 1.0).count()
    real_negatives = total - real_positives

    results = []
    for t in thresholds:
        t_f = float(t)
        pred = prob_df.withColumn("pred_t", (F.col("prob_pos") >= t_f).cast("double"))
        cm = {
            (float(r["label"]), float(r["pred_t"])): r["count"]
            for r in pred.groupBy("label", "pred_t").count().collect()
        }
        tp = cm.get((1.0, 1.0), 0)
        fp = cm.get((0.0, 1.0), 0)
        fn = cm.get((1.0, 0.0), 0)
        tn = cm.get((0.0, 0.0), 0)

        precision  = _div(tp, tp + fp)
        recall     = _div(tp, tp + fn)
        f1         = _div(2.0 * precision * recall, precision + recall)
        accuracy   = _div(tp + tn, total)
        specificity = _div(tn, tn + fp)
        fpr        = _div(fp, fp + tn)
        predicted_positive = tp + fp

        results.append({
            "threshold": t_f,
            "tp": int(tp), "fp": int(fp), "fn": int(fn), "tn": int(tn),
            "precision": round(precision, 5),
            "recall": round(recall, 5),
            "f1": round(f1, 5),
            "accuracy": round(accuracy, 5),
            "specificity": round(specificity, 5),
            "fpr": round(fpr, 5),
            "predicted_positive": int(predicted_positive),
            "coverage_rate": round(_div(predicted_positive, total), 5),
        })

    prob_df.unpersist()
    return results, real_positives, real_negatives, total


# ---------------------------------------------------------------------------
# 2. Calibration (reliability diagram)
# ---------------------------------------------------------------------------

def calibration_analysis(predictions_df, n_buckets=10):
    """Découpe l'espace de probabilité en n_buckets déciles.

    Pour chaque bucket, calcule :
      - mean predicted probability
      - fraction of positives (empirical probability)
      - count

    Un modèle bien calibré a mean_pred ≈ fraction_pos.
    """
    prob_df = predictions_df.withColumn(
        "prob_pos",
        F.udf(lambda v: float(v[1]) if v is not None else 0.0, DoubleType())(F.col("probability")),
    ).select("label", "prob_pos")

    bucketed = prob_df.withColumn(
        "bucket",
        (F.floor(F.col("prob_pos") * n_buckets) / n_buckets).cast("double"),
    )

    cal = (
        bucketed.groupBy("bucket")
        .agg(
            F.count("*").alias("count"),
            F.avg("prob_pos").alias("mean_pred_prob"),
            F.avg("label").alias("fraction_pos"),
        )
        .orderBy("bucket")
    )
    return cal


# ---------------------------------------------------------------------------
# 3. Trouver seuils optimaux
# ---------------------------------------------------------------------------

def find_optimal_thresholds(threshold_rows):
    """Identifie plusieurs seuils optimaux selon différentes stratégies."""
    # Seuil maximisant F1
    best_f1 = max(threshold_rows, key=lambda r: r["f1"])

    # Seuil maximisant Recall avec Precision >= 0.15
    candidates_15 = [r for r in threshold_rows if r["precision"] >= 0.15]
    best_recall_at_15 = max(candidates_15, key=lambda r: r["recall"]) if candidates_15 else None

    # Seuil maximisant Recall avec Precision >= 0.20
    candidates_20 = [r for r in threshold_rows if r["precision"] >= 0.20]
    best_recall_at_20 = max(candidates_20, key=lambda r: r["recall"]) if candidates_20 else None

    # Seuil par défaut 0.5 (baseline)
    default_05 = next((r for r in threshold_rows if abs(r["threshold"] - 0.5) < 0.01), None)

    return {
        "best_f1": best_f1,
        "best_recall_at_precision_15pct": best_recall_at_15,
        "best_recall_at_precision_20pct": best_recall_at_20,
        "default_threshold_0_50": default_05,
    }


# ---------------------------------------------------------------------------
# 4. Fiabilité : stabilité par partition (user_session modulo N)
# ---------------------------------------------------------------------------

def reliability_analysis(predictions_df, n_folds=5):
    """Évalue la stabilité des métriques sur N sous-ensembles pseudo-aléatoires.

    Utilise xxhash64(user_session) modulo n_folds pour créer des folds.
    Si l'écart-type des Recall/Precision est faible → modèle stable.
    """
    prob_df = predictions_df.withColumn(
        "prob_pos",
        F.udf(lambda v: float(v[1]) if v is not None else 0.0, DoubleType())(F.col("probability")),
    ).withColumn(
        "fold", F.pmod(F.xxhash64("user_session"), F.lit(n_folds))
    ).withColumn(
        "pred_default", (F.col("prob_pos") >= 0.5).cast("double")
    ).select("label", "prob_pos", "fold", "pred_default")

    fold_rows = []
    for fold_id in range(n_folds):
        fold_df = prob_df.filter(F.col("fold") == fold_id)
        cm = {
            (float(r["label"]), float(r["pred_default"])): r["count"]
            for r in fold_df.groupBy("label", "pred_default").count().collect()
        }
        tp = cm.get((1.0, 1.0), 0)
        fp = cm.get((0.0, 1.0), 0)
        fn = cm.get((1.0, 0.0), 0)
        tn = cm.get((0.0, 0.0), 0)
        total_fold = tp + fp + fn + tn
        prec = _div(tp, tp + fp)
        rec  = _div(tp, tp + fn)
        f1   = _div(2 * prec * rec, prec + rec)
        fold_rows.append({
            "fold": fold_id,
            "total": total_fold,
            "tp": tp, "fp": fp, "fn": fn, "tn": tn,
            "precision": round(prec, 5),
            "recall": round(rec, 5),
            "f1": round(f1, 5),
        })

    # Calcul std
    recalls    = [r["recall"] for r in fold_rows]
    precisions = [r["precision"] for r in fold_rows]
    f1s        = [r["f1"] for r in fold_rows]

    def std(lst):
        mean = sum(lst) / len(lst)
        return math.sqrt(sum((x - mean) ** 2 for x in lst) / len(lst))

    stability = {
        "fold_metrics": fold_rows,
        "recall_std": round(std(recalls), 5),
        "precision_std": round(std(precisions), 5),
        "f1_std": round(std(f1s), 5),
        "recall_mean": round(sum(recalls) / len(recalls), 5),
        "precision_mean": round(sum(precisions) / len(precisions), 5),
        "f1_mean": round(sum(f1s) / len(f1s), 5),
    }
    return stability


# ---------------------------------------------------------------------------
# 5. Évaluation du gain métier (Business lift)
# ---------------------------------------------------------------------------

def business_lift(threshold_rows, real_positives, total):
    """Calcule le lift par rapport à une sélection aléatoire.

    Lift = (precision du modèle) / (taux de base de positifs)
    Coverage = % de la population ciblée.
    """
    base_rate = _div(real_positives, total)
    lift_rows = []
    for r in threshold_rows:
        lift = _div(r["precision"], base_rate) if base_rate > 0 else 0.0
        lift_rows.append({
            "threshold": r["threshold"],
            "precision": r["precision"],
            "recall": r["recall"],
            "coverage_rate": r["coverage_rate"],
            "lift": round(lift, 3),
            "predicted_positive": r["predicted_positive"],
        })
    return lift_rows, base_rate


# ---------------------------------------------------------------------------
# Pipeline principal
# ---------------------------------------------------------------------------

def run_evaluation(predictions_path, metrics_path, output_path):
    spark = (
        SparkSession.builder.appName("ML-Evaluation-PhaseF")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    print(f"\n{'='*60}")
    print("  PHASE F — Évaluation du modèle ML")
    print(f"{'='*60}\n")

    # Chargement des artefacts Phase E
    print(f"[1/5] Chargement des prédictions : {predictions_path}", flush=True)
    pred_df = spark.read.parquet(predictions_path).cache()
    total_test = pred_df.count()
    print(f"      Total exemples de test : {total_test}", flush=True)

    print(f"[2/5] Chargement des métriques Phase E : {metrics_path}", flush=True)
    metrics_e = spark.read.parquet(metrics_path).collect()[0].asDict()
    print(f"      Métriques Phase E chargées (version : {metrics_e.get('model_version', '?')})", flush=True)

    # --- Analyse seuils ---
    print("[3/5] Analyse par seuil (Precision / Recall / F1)...", flush=True)
    threshold_rows, real_pos, real_neg, total = threshold_analysis(pred_df)
    print(f"      Positifs réels : {real_pos} / {total} ({100.0*real_pos/total:.2f}%)", flush=True)

    optimal = find_optimal_thresholds(threshold_rows)

    # --- Calibration ---
    print("[4/5] Analyse de calibration...", flush=True)
    cal_df = calibration_analysis(pred_df)

    # --- Fiabilité ---
    print("[5/5] Analyse de fiabilité (stabilité par fold)...", flush=True)
    stability = reliability_analysis(pred_df)

    # --- Lift métier ---
    lift_rows, base_rate = business_lift(threshold_rows, real_pos, total)

    # -----------------------------------------------------------------------
    # Rapport JSON
    # -----------------------------------------------------------------------
    report = {
        "phase": "F - ML Model Evaluation",
        "phase_e_metrics": {k: metrics_e.get(k) for k in [
            "model_version", "training_date", "input_path",
            "train_size", "test_size", "test_positives",
            "tp", "tn", "fp", "fn",
            "accuracy", "precision_purchase", "recall_purchase",
            "f1_purchase", "roc_auc", "pr_auc",
            "baseline_accuracy", "baseline_pr_auc",
        ]},
        "dataset_summary": {
            "total_test_examples": total,
            "real_positives": real_pos,
            "real_negatives": real_neg,
            "positive_rate_pct": round(100.0 * real_pos / total, 3),
            "imbalance_ratio": round(_div(real_neg, real_pos), 1),
        },
        "threshold_analysis": threshold_rows,
        "optimal_thresholds": optimal,
        "business_lift": lift_rows,
        "base_rate": round(base_rate, 5),
        "stability": stability,
    }

    # -----------------------------------------------------------------------
    # Affichage résumé console
    # -----------------------------------------------------------------------
    print("\n" + "="*60)
    print("  RÉSUMÉ — MÉTRIQUES PHASE E (seuil = 0.5)")
    print("="*60)
    for k in ["model_version", "train_size", "test_size", "tp", "tn", "fp", "fn",
              "precision_purchase", "recall_purchase", "f1_purchase", "roc_auc", "pr_auc"]:
        print(f"  {k:30s} : {metrics_e.get(k)}")

    print("\n" + "="*60)
    print("  SEUILS OPTIMAUX")
    print("="*60)
    for strategy, row in optimal.items():
        if row:
            print(f"\n  Stratégie : {strategy}")
            print(f"    Seuil      : {row['threshold']}")
            print(f"    Precision  : {row['precision']:.4f}  ({row['precision']*100:.1f}%)")
            print(f"    Recall     : {row['recall']:.4f}  ({row['recall']*100:.1f}%)")
            print(f"    F1         : {row['f1']:.4f}")
            print(f"    Prédictions positives : {row['predicted_positive']} ({row['coverage_rate']*100:.1f}% couverture)")

    print("\n" + "="*60)
    print("  FIABILITÉ DU MODÈLE (stabilité inter-folds)")
    print("="*60)
    print(f"  Recall   mean={stability['recall_mean']:.4f}  std={stability['recall_std']:.4f}")
    print(f"  Precision mean={stability['precision_mean']:.4f}  std={stability['precision_std']:.4f}")
    print(f"  F1       mean={stability['f1_mean']:.4f}  std={stability['f1_std']:.4f}")
    if stability['recall_std'] < 0.03:
        print("  → Modèle STABLE (std Recall < 0.03)")
    elif stability['recall_std'] < 0.07:
        print("  → Modèle MOYENNEMENT STABLE (std Recall < 0.07)")
    else:
        print("  → Modèle INSTABLE (std Recall >= 0.07) — attention")

    print("\n" + "="*60)
    print("  LIFT MÉTIER (taux de base : {:.2f}%)".format(base_rate * 100))
    print("="*60)
    print(f"  {'Seuil':>8} | {'Precision':>10} | {'Recall':>8} | {'Lift':>6} | {'Couverture':>10}")
    print("  " + "-"*55)
    for lr in lift_rows:
        flag = " ← MAX F1" if lr["threshold"] == optimal["best_f1"]["threshold"] else ""
        print(
            f"  {lr['threshold']:>8.2f} | {lr['precision']*100:>9.1f}% | "
            f"{lr['recall']*100:>7.1f}% | {lr['lift']:>6.2f}x | "
            f"{lr['coverage_rate']*100:>9.1f}%{flag}"
        )

    print("\n" + "="*60)
    print("  CALIBRATION (bucket → fraction réelle de positifs)")
    print("="*60)
    cal_df.show(20, truncate=False)

    # -----------------------------------------------------------------------
    # Sauvegarde HDFS
    # -----------------------------------------------------------------------
    output_path = output_path.rstrip("/")

    # Threshold analysis — Parquet
    thr_path = f"{output_path}/threshold_analysis"
    spark.createDataFrame(threshold_rows).write.mode("overwrite").parquet(thr_path)
    print(f"\n[OK] Analyse seuils sauvegardée : {thr_path}", flush=True)

    # Calibration — Parquet
    cal_path = f"{output_path}/calibration_buckets"
    cal_df.write.mode("overwrite").parquet(cal_path)
    print(f"[OK] Calibration sauvegardée    : {cal_path}", flush=True)

    # Rapport JSON — écrit localement puis copié dans HDFS via Spark
    report_json = json.dumps(report, indent=2, default=str)
    # On utilise Spark pour écrire le JSON dans HDFS via un DataFrame
    report_path = f"{output_path}/report"
    spark.createDataFrame([{"report_json": report_json}]).write.mode("overwrite").parquet(report_path)
    print(f"[OK] Rapport sauvegardé         : {report_path}", flush=True)

    print("\n[OK] Phase F — Évaluation terminée.\n", flush=True)
    spark.stop()


# ---------------------------------------------------------------------------
# Entrée
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(description="Phase F - ML Model Evaluation")
    parser.add_argument(
        "--predictions",
        required=True,
        help="Chemin HDFS vers les prédictions Phase E (Parquet)",
    )
    parser.add_argument(
        "--metrics",
        required=True,
        help="Chemin HDFS vers les métriques Phase E (Parquet)",
    )
    parser.add_argument(
        "--output",
        required=True,
        help="Chemin HDFS de destination pour les artefacts d'évaluation",
    )
    args = parser.parse_args()
    run_evaluation(args.predictions, args.metrics, args.output)


if __name__ == "__main__":
    main()
