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
    """Agrège les événements Silver au grain session utilisateur via Spark SQL.

    Granularité : (user_id, user_session)
    Clé Hudi : session_key = concat(coalesce(user_id, 'anonymous'), '_', user_session)
    Partition : session_date = to_date(min(event_time))
    Règle de rebond : is_bounce = (total_events == 1)
    """
    df.createOrReplaceTempView("click_events")
    sessions = df.sparkSession.sql(
        """
        SELECT
            CONCAT(COALESCE(CAST(user_id AS STRING), 'anonymous'), '_', user_session) AS session_key,
            user_session,
            user_id,
            TO_DATE(MIN(event_time)) AS session_date,
            MIN(event_time) AS session_start,
            MAX(event_time) AS session_end,
            CAST(UNIX_TIMESTAMP(MAX(event_time)) - UNIX_TIMESTAMP(MIN(event_time)) AS BIGINT) AS duration_seconds,
            CAST(COUNT(*) AS BIGINT) AS total_events,
            CAST(COUNT(DISTINCT product_id) AS BIGINT) AS unique_products,
            CAST(SUM(CASE WHEN event_type = 'view' THEN 1 ELSE 0 END) AS BIGINT) AS total_views,
            CAST(SUM(CASE WHEN event_type = 'cart' THEN 1 ELSE 0 END) AS BIGINT) AS total_carts,
            CAST(SUM(CASE WHEN event_type = 'purchase' THEN 1 ELSE 0 END) AS BIGINT) AS total_purchases,
            ROUND(SUM(CASE WHEN event_type = 'purchase' THEN price ELSE 0 END), 2) AS purchase_value,
            SUM(CASE WHEN event_type = 'purchase' THEN 1 ELSE 0 END) > 0 AS is_converted,
            COUNT(*) = 1 AS is_bounce
        FROM click_events
        WHERE user_session IS NOT NULL AND TRIM(user_session) <> ''
        GROUP BY user_id, user_session
        """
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
    """Construit les métriques de rétention de cohortes quotidiennes via Spark SQL.

    Règles :
    - Exclut les utilisateurs anonymes (user_id IS NULL)
    - cohort_date = min(event_date) par user_id
    - day_number = datediff(event_date, cohort_date)
    - retention_rate = round(100.0 * active_users / cohort_size, 2)
    """
    df.createOrReplaceTempView("click_events")
    cohorts = df.sparkSession.sql(
        """
        WITH activity AS (
            SELECT DISTINCT user_id, event_date
            FROM click_events
            WHERE user_id IS NOT NULL
        ),
        first_seen AS (
            SELECT user_id, MIN(event_date) AS cohort_date
            FROM activity
            GROUP BY user_id
        ),
        sizes AS (
            SELECT cohort_date, CAST(COUNT(DISTINCT user_id) AS BIGINT) AS cohort_size
            FROM first_seen
            GROUP BY cohort_date
        ),
        active AS (
            SELECT f.cohort_date,
                   a.event_date,
                   CAST(COUNT(DISTINCT a.user_id) AS BIGINT) AS active_users
            FROM activity a
            JOIN first_seen f USING (user_id)
            GROUP BY f.cohort_date, a.event_date
        )
        SELECT
            a.cohort_date,
            a.event_date,
            CAST(DATEDIFF(a.event_date, a.cohort_date) AS INT) AS day_number,
            s.cohort_size,
            a.active_users,
            ROUND(100.0 * a.active_users / s.cohort_size, 2) AS retention_rate
        FROM active a
        JOIN sizes s USING (cohort_date)
        """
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
    parser.add_argument("--input", required=True, help="Chemin de la table Apache Hudi Silver")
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
        silver_df = spark.read.format("hudi").load(args.input)
        write_gold_analytics_tables(silver_df, args.output_dir)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
