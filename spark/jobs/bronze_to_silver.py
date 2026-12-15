import argparse

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    DoubleType,
)


def get_schema():
    """
    Définit explicitement la structure des événements JSON.
    Cela évite de laisser Spark deviner les types des colonnes.
    """

    event_schema = StructType([
        StructField("event_time", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("product_id", LongType(), True),
        StructField("category_id", StringType(), True),
        StructField("category_code", StringType(), True),
        StructField("brand", StringType(), True),
        StructField("price", DoubleType(), True),
        StructField("user_id", LongType(), True),
        StructField("user_session", StringType(), True),
    ])

    kafka_schema = StructType([
        StructField("topic", StringType(), True),
        StructField("partition", LongType(), True),
        StructField("offset", LongType(), True),
    ])

    return StructType([
        StructField("event", event_schema, True),
        StructField("_kafka", kafka_schema, True),
        StructField("_corrupt_record", StringType(), True),
    ])


def read_bronze(spark, input_path):
    """Lit les événements JSONL depuis HDFS Bronze."""

    return (
        spark.read
        .schema(get_schema())
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .json(input_path)
    )


def deduplicate_events(df):
    """
    Déduplique les événements avec topic + partition + offset.
    Les événements sans métadonnées Kafka complètes sont conservés
    pour être isolés dans Rejects.
    """

    df_with_keys = (
        df
        .withColumn("_kafka_topic", F.col("_kafka.topic"))
        .withColumn("_kafka_partition", F.col("_kafka.partition"))
        .withColumn("_kafka_offset", F.col("_kafka.offset"))
    )

    has_kafka_metadata = (
        F.col("_kafka_topic").isNotNull()
        & F.col("_kafka_partition").isNotNull()
        & F.col("_kafka_offset").isNotNull()
    )

    identified = (
        df_with_keys
        .filter(has_kafka_metadata)
        .dropDuplicates([
            "_kafka_topic",
            "_kafka_partition",
            "_kafka_offset",
        ])
        .drop(
            "_kafka_topic",
            "_kafka_partition",
            "_kafka_offset",
        )
    )

    unidentified = (
        df_with_keys
        .filter(~has_kafka_metadata)
        .drop(
            "_kafka_topic",
            "_kafka_partition",
            "_kafka_offset",
        )
    )

    return identified.unionByName(unidentified)

def transform_events(df):
    """Aplatit les données et convertit les dates."""

    event_time_raw = F.col("event.event_time")

    # Format original du dataset :
    # 2019-10-01 05:30:07 UTC
    original_format = F.to_timestamp(
        event_time_raw,
        "yyyy-MM-dd HH:mm:ss 'UTC'"
    )

    # Format ISO UTC des événements de test :
    # 2026-11-22T12:20:00Z
    iso_format = F.to_timestamp(
        event_time_raw,
        "yyyy-MM-dd'T'HH:mm:ssX"
    )

    parsed_event_time = F.coalesce(
        original_format,
        iso_format,
    )

    return df.select(
        F.col("event.event_time").alias("event_time_raw"),
        parsed_event_time.alias("event_time"),
        F.col("event.event_type").alias("event_type"),
        F.col("event.product_id").alias("product_id"),
        F.col("event.category_id").alias("category_id"),
        F.col("event.category_code").alias("category_code"),
        F.col("event.brand").alias("brand"),
        F.col("event.price").alias("price"),
        F.col("event.user_id").alias("user_id"),
        F.col("event.user_session").alias("user_session"),
        F.col("_kafka.topic").alias("kafka_topic"),
        F.col("_kafka.partition").alias("kafka_partition"),
        F.col("_kafka.offset").alias("kafka_offset"),
        F.col("_corrupt_record").alias("corrupt_record"),
    ).withColumn(
        "event_date",
        F.to_date("event_time"),
    )


def validate_events(df):
    """
    Ajoute un motif de rejet pour chaque événement invalide.
    Un événement qui présente plusieurs problèmes conserve
    tous ses motifs de rejet.
    """

    rejection_reasons = F.concat_ws(
        "|",
        F.array_remove(
            F.array(

                F.when(
                    F.col("corrupt_record").isNotNull(),
                    F.lit("invalid_json")
                ).otherwise(F.lit("")),

                F.when(
                    F.col("event_type").isNull()
                    | ~F.col("event_type").isin("view", "cart", "purchase"),
                    F.lit("invalid_event_type")
                ).otherwise(F.lit("")),

                F.when(
                    F.col("product_id").isNull()
                    | (F.col("product_id") <= 0),
                    F.lit("invalid_product_id")
                ).otherwise(F.lit("")),

                F.when(
                    F.col("user_id").isNull()
                    | (F.col("user_id") <= 0),
                    F.lit("invalid_user_id")
                ).otherwise(F.lit("")),

                F.when(
                    F.col("event_time").isNull(),
                    F.lit("invalid_event_time")
                ).otherwise(F.lit("")),

                F.when(
                    F.col("price").isNull(),
                    F.lit("missing_price")
                ).otherwise(F.lit("")),

                F.when(
                    F.col("price") < 0,
                    F.lit("negative_price")
                ).otherwise(F.lit("")),

                F.when(
                    F.col("user_session").isNull()
                    | (F.length(F.trim(F.col("user_session"))) == 0),
                    F.lit("missing_user_session")
                ).otherwise(F.lit("")),

                F.when(
                    F.col("kafka_topic").isNull()
                    | F.col("kafka_partition").isNull()
                    | F.col("kafka_offset").isNull(),
                    F.lit("missing_kafka_metadata")
                ).otherwise(F.lit("")),
            ),
            ""
        )
    )
    return df.withColumn(
        "rejection_reason",
        rejection_reasons,
    )


def deduplicate_business_events(df):
    """
    Identifie les doublons métier parmi les événements valides et leur attribue
    le motif de rejet 'duplicate_business_event'.
    Seul le premier événement selon l'ordre déterministe
    (kafka_topic, kafka_partition, kafka_offset) est conservé dans Silver.
    """
    business_cols = [
        "event_time", "event_type", "product_id", "category_id",
        "category_code", "brand", "price", "user_id", "user_session"
    ]

    w = (
        Window.partitionBy(*business_cols)
        .orderBy("kafka_topic", "kafka_partition", "kafka_offset")
    )

    df_valid = df.filter(F.col("rejection_reason") == "")
    df_invalid = df.filter(F.col("rejection_reason") != "")

    df_valid_ranked = df_valid.withColumn("_rank", F.row_number().over(w))

    df_valid_updated = df_valid_ranked.withColumn(
        "rejection_reason",
        F.when(F.col("_rank") == 1, F.lit("")).otherwise(F.lit("duplicate_business_event"))
    ).drop("_rank")

    return df_valid_updated.unionByName(df_invalid)


def _get_silver_hudi_options(table_name="silver_events"):
    """Options Apache Hudi Copy-On-Write pour la table Silver.

    - Clé d'enregistrement : métadonnées Kafka (topic, partition, offset),
      uniques par événement après déduplication.
    - Partition : event_date (partitionnement Hive).
    - precombine.field : updated_at, horodatage technique de l'ingestion.
    """
    return {
        "hoodie.table.name": table_name,
        "hoodie.datasource.write.table.type": "COPY_ON_WRITE",
        "hoodie.datasource.write.operation": "insert_overwrite",
        "hoodie.datasource.write.recordkey.field": "kafka_topic,kafka_partition,kafka_offset",
        "hoodie.datasource.write.precombine.field": "updated_at",
        "hoodie.datasource.write.partitionpath.field": "event_date",
        "hoodie.datasource.write.hive_style_partitioning": "true",
        "hoodie.upsert.shuffle.parallelism": "4",
        "hoodie.insert.shuffle.parallelism": "4",
        "hoodie.metadata.enable": "false",
    }


def write_outputs(df, silver_path, rejects_path):
    """Sépare les événements valides et invalides.

    Silver est écrit au format Apache Hudi COW, Rejects en Parquet.
    On met en cache le DataFrame source pour éviter de recalculer le pipeline
    complet (Window + coalesce) deux fois : une fois pour Silver, une fois pour Rejects.
    """
    # Mise en cache du DataFrame source avant la double lecture
    df.cache()

    valid_events = df.filter(F.col("rejection_reason") == "")
    rejected_events = df.filter(F.col("rejection_reason") != "")

    silver_events = valid_events.drop(
        "corrupt_record", "rejection_reason", "event_time_raw"
    ).withColumn("updated_at", F.current_timestamp())
    rejects_events = rejected_events.drop("event_time_raw")

    print("Écriture des événements Silver (Apache Hudi COW)...", flush=True)
    silver_events.write.format("hudi").options(
        **_get_silver_hudi_options()
    ).mode("append").save(silver_path)
    print("Écriture Silver terminée.", flush=True)

    print("Écriture des événements Rejects...", flush=True)
    rejects_events.write.mode("errorifexists").parquet(rejects_path)
    print("Écriture Rejects terminée.", flush=True)

    # Libération du cache après les deux écritures
    df.unpersist()


def main():
    parser = argparse.ArgumentParser(
        description="Traitement des données Bronze vers Silver"
    )
    parser.add_argument(
        "--input",
        required=True,
        help="Chemin HDFS des données Bronze"
    )
    parser.add_argument(
        "--silver-output",
        required=True,
        help="Chemin HDFS de sortie Silver"
    )
    parser.add_argument(
        "--rejects-output",
        required=True,
        help="Chemin HDFS des événements rejetés"
    )

    args = parser.parse_args()

    spark = (
        SparkSession.builder
        .appName("BronzeToSilver")
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.adaptive.enabled", "false")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:
        # 1. Lecture des données Bronze
        print("Lecture des données Bronze...", flush=True)
        bronze_df = read_bronze(spark, args.input)

        # 2. Déduplication Kafka
        print("Déduplication des événements Kafka...", flush=True)
        deduplicated_df = deduplicate_events(bronze_df).coalesce(8)

        # 3. Transformation
        print("Transformation des événements...", flush=True)
        transformed_df = transform_events(deduplicated_df)

        # 4. Validation
        print("Validation des événements...", flush=True)
        validated_df = validate_events(transformed_df)

        # 5. Déduplication métier (Option 2 : traçabilité dans Rejects)
        print("Déduplication métier des événements...", flush=True)
        silver_ready_df = deduplicate_business_events(validated_df)

        # 6. Écriture des résultats finaux
        print("Écriture des résultats Silver et Rejects...", flush=True)

        write_outputs(
            silver_ready_df,
            args.silver_output,
            args.rejects_output
        )

        print("Traitement Bronze vers Silver terminé.", flush=True)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
