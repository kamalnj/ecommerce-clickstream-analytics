"""Pipeline Gold Analytics : Sessions et Cohortes au format Apache Hudi COW.

Produit les tables :
- sessions : parcours et métriques de session (durée, rebond, conversion)
- cohort_metrics : analyse de rétention quotidienne des utilisateurs
"""
import argparse
import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def build_sessions_df(df):
    """Agrège les événements Silver au grain session utilisateur.

    Granularité : (user_id, user_session)
    Clé Hudi : session_key = concat(coalesce(user_id, 'anonymous'), '_', user_session)
    Partition : session_date = to_date(min(event_time))
    Règle de rebond : is_bounce = (total_events == 1)
    """
    # Filtrer les sessions vides si présentes
    valid_df = df.filter(F.col("user_session").isNotNull() & (F.trim(F.col("user_session")) != ""))

    sessions = (
        valid_df.groupBy("user_id", "user_session")
        .agg(
            F.min("event_time").alias("session_start"),
            F.max("event_time").alias("session_end"),
            F.count("*").cast("long").alias("total_events"),
            F.countDistinct("product_id").cast("long").alias("unique_products"),
            F.sum(F.when(F.col("event_type") == "view", 1).otherwise(0)).cast("long").alias("total_views"),
            F.sum(F.when(F.col("event_type") == "cart", 1).otherwise(0)).cast("long").alias("total_carts"),
            F.sum(F.when(F.col("event_type") == "purchase", 1).otherwise(0)).cast("long").alias("total_purchases"),
            F.round(
                F.coalesce(
                    F.sum(F.when(F.col("event_type") == "purchase", F.col("price"))),
                    F.lit(0.0),
                ),
                2,
            ).alias("purchase_value"),
        )
        .withColumn("session_date", F.to_date(F.col("session_start")))
        .withColumn(
            "duration_seconds",
            (F.unix_timestamp("session_end") - F.unix_timestamp("session_start")).cast("long"),
        )
        .withColumn("is_converted", F.col("total_purchases") > 0)
        .withColumn("is_bounce", F.col("total_events") == 1)
        .withColumn(
            "session_key",
            F.concat(
                F.coalesce(F.col("user_id").cast("string"), F.lit("anonymous")),
                F.lit("_"),
                F.col("user_session"),
            ),
        )
    )

    # Réorganisation claire des colonnes
    cols_order = [
        "session_key",
        "user_session",
        "user_id",
        "session_date",
        "session_start",
        "session_end",
        "duration_seconds",
        "total_events",
        "unique_products",
        "total_views",
        "total_carts",
        "total_purchases",
        "purchase_value",
        "is_converted",
        "is_bounce",
    ]
    return sessions.select(cols_order)


def build_cohorts_df(df):
    """Construit les métriques de rétention de cohortes quotidiennes.

    Règles :
    - Exclut les utilisateurs anonymes (user_id IS NULL)
    - cohort_date = min(event_date) par user_id
    - day_number = datediff(event_date, cohort_date)
    - retention_rate = round(100.0 * active_users / cohort_size, 2)
    """
    # Exclure les anonymes
    known_users = df.filter(F.col("user_id").isNotNull())

    # Date d'activité par user
    user_activity = (
        known_users.select("user_id", "event_date")
        .distinct()
    )

    # Date de première activité (cohorte d'origine)
    first_seen = (
        user_activity.groupBy("user_id")
        .agg(F.min("event_date").alias("cohort_date"))
    )

    # Taille initiale de chaque cohorte
    cohort_sizes = (
        first_seen.groupBy("cohort_date")
        .agg(F.countDistinct("user_id").cast("long").alias("cohort_size"))
    )

    # Utilisateurs actifs par cohorte et par date
    active_by_cohort_date = (
        user_activity.join(first_seen, on="user_id", how="inner")
        .groupBy("cohort_date", "event_date")
        .agg(F.countDistinct("user_id").cast("long").alias("active_users"))
    )

    # Assemblage des métriques
    cohorts = (
        active_by_cohort_date.join(cohort_sizes, on="cohort_date", how="inner")
        .withColumn("day_number", F.datediff(F.col("event_date"), F.col("cohort_date")).cast("integer"))
        .withColumn(
            "retention_rate",
            F.round((F.col("active_users") / F.col("cohort_size")) * 100.0, 2),
        )
    )

    cols_order = [
        "cohort_date",
        "event_date",
        "day_number",
        "cohort_size",
        "active_users",
        "retention_rate",
    ]
    return cohorts.select(cols_order)


def _get_hudi_options(table_name, record_key, partition_field):
    """Options Hudi COW avec insert_overwrite et updated_at."""
    return {
        "hoodie.table.name": table_name,
        "hoodie.datasource.write.table.type": "COPY_ON_WRITE",
        "hoodie.datasource.write.operation": "insert_overwrite",
        "hoodie.datasource.write.recordkey.field": record_key,
        "hoodie.datasource.write.precombine.field": "updated_at",
        "hoodie.datasource.write.partitionpath.field": partition_field,
        "hoodie.datasource.write.hive_style_partitioning": "true",
        "hoodie.upsert.shuffle.parallelism": "4",
        "hoodie.insert.shuffle.parallelism": "4",
        "hoodie.metadata.enable": "false",
    }


def write_gold_analytics_tables(df, output_base):
    """Calcule et écrit les tables sessions et cohort_metrics au format Hudi COW."""
    df.cache()
    current_ts = F.current_timestamp()

    # 1. sessions
    print("Construction et écriture Hudi : sessions...", flush=True)
    sessions_df = build_sessions_df(df).withColumn("updated_at", current_ts)
    sessions_opts = _get_hudi_options(
        table_name="gold_sessions",
        record_key="session_key",
        partition_field="session_date",
    )
    sessions_df.write.format("hudi").options(**sessions_opts).mode("append").save(
        f"{output_base}/sessions"
    )

    # 2. cohort_metrics
    print("Construction et écriture Hudi : cohort_metrics...", flush=True)
    cohorts_df = build_cohorts_df(df).withColumn("updated_at", current_ts)
    cohorts_opts = _get_hudi_options(
        table_name="gold_cohort_metrics",
        record_key="cohort_date,event_date",
        partition_field="cohort_date",
    )
    cohorts_df.write.format("hudi").options(**cohorts_opts).mode("append").save(
        f"{output_base}/cohort_metrics"
    )

    df.unpersist()
    print("Écriture des tables Gold Analytics Hudi terminée avec succès.", flush=True)


def main():
    parser = argparse.ArgumentParser(description="Silver to Gold Analytics - Sessions & Cohortes Hudi")
    parser.add_argument("--input", required=True, help="Chemin Parquet de la couche Silver")
    parser.add_argument("--output-dir", required=True, help="Répertoire racine de destination pour Gold Analytics")
    args = parser.parse_args()

    spark = (
        SparkSession.builder
        .appName("GoldAnalyticsHudi")
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.adaptive.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        print(f"Lecture Silver depuis : {args.input}", flush=True)
        silver_df = spark.read.parquet(args.input)
        write_gold_analytics_tables(silver_df, args.output_dir)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
