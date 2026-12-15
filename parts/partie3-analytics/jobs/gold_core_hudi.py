import argparse
import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# Import direct et propre des constructeurs métier audités
from silver_to_gold import (
    build_daily_metrics,
    build_product_performance,
    build_category_performance,
    build_conversion_metrics,
)


def _get_base_hudi_options(table_name, record_key, partition_field="event_date"):
    """Options standardisées pour Hudi Copy-On-Write (COW).

    Architecture & Gouvernance des partitions :
    - On utilise 'insert_overwrite' pour garantir le remplacement atomique et intégral
      de la partition recalculée (évite les lignes orphelines/fantômes en cas de recalcul).
    - precombine.field fixé sur 'updated_at' (timestamp technique d'injection)
      pour avoir un champ de version monotone et déterministe.
    """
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


def write_gold_tables_hudi(df, output_base):
    """Calcule et écrit les quatre tables Gold au format Apache Hudi COW.

    Layout :
      - output_base/daily_metrics
      - output_base/product_performance
      - output_base/category_performance
      - output_base/conversion_metrics
    """
    # Mise en cache du dataframe Silver pour éviter les recalculs répétés
    df.cache()

    # Horodatage technique d'ingestion pour le versioning et le precombine
    current_ts = F.current_timestamp()

    # 1. daily_metrics
    print("Écriture Gold Hudi: daily_metrics...", flush=True)
    daily_df = build_daily_metrics(df).withColumn("updated_at", current_ts)
    daily_opts = _get_base_hudi_options(
        table_name="gold_daily_metrics",
        record_key="event_date",
        partition_field="event_date",
    )
    daily_df.write.format("hudi").options(**daily_opts).mode("append").save(
        f"{output_base}/daily_metrics"
    )

    # 2. product_performance
    print("Écriture Gold Hudi: product_performance...", flush=True)
    prod_df = build_product_performance(df).withColumn("updated_at", current_ts)
    prod_opts = _get_base_hudi_options(
        table_name="gold_product_performance",
        record_key="event_date,product_id",
        partition_field="event_date",
    )
    prod_df.write.format("hudi").options(**prod_opts).mode("append").save(
        f"{output_base}/product_performance"
    )

    # 3. category_performance
    print("Écriture Gold Hudi: category_performance...", flush=True)
    cat_df = build_category_performance(df).withColumn("updated_at", current_ts)
    cat_opts = _get_base_hudi_options(
        table_name="gold_category_performance",
        record_key="event_date,category_id",
        partition_field="event_date",
    )
    cat_df.write.format("hudi").options(**cat_opts).mode("append").save(
        f"{output_base}/category_performance"
    )

    # 4. conversion_metrics
    print("Écriture Gold Hudi: conversion_metrics...", flush=True)
    conv_df = build_conversion_metrics(df).withColumn("updated_at", current_ts)
    conv_opts = _get_base_hudi_options(
        table_name="gold_conversion_metrics",
        record_key="event_date",
        partition_field="event_date",
    )
    conv_df.write.format("hudi").options(**conv_opts).mode("append").save(
        f"{output_base}/conversion_metrics"
    )

    df.unpersist()
    print("Écriture des 4 tables Gold Hudi terminée avec succès.", flush=True)


def main():
    parser = argparse.ArgumentParser(
        description="Silver vers Gold Core - Tables analytiques Apache Hudi"
    )
    parser.add_argument(
        "--input",
        required=True,
        help="Chemin de la table Apache Hudi Silver (ex: /silver/airflow/date=YYYY-MM-DD)"
    )
    parser.add_argument(
        "--output-dir",
        required=True,
        help="Répertoire racine de destination pour les tables Gold Hudi"
    )
    args = parser.parse_args()

    spark = (
        SparkSession.builder
        .appName("GoldCoreHudi")
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.adaptive.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        print(f"Lecture des données Silver depuis : {args.input}", flush=True)
        silver_df = spark.read.format("hudi").load(args.input)
        write_gold_tables_hudi(silver_df, args.output_dir)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
