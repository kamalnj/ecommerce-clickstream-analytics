"""
Ingestion Kafka -> HDFS Bronze en Spark Structured Streaming.

Remplace l'ancien consommateur Python (consumer/consumer_hdfs.py).
Chaque micro-lot ecrit un fichier JSONL dans
/bronze/evenements_web/date=YYYY-MM-DD/, avec la meme enveloppe que celle
attendue en aval par Silver :

    {"event": {...}, "_kafka": {"topic", "partition", "offset"}}

Les offsets Kafka ne sont valides par Spark qu'apres l'ecriture reussie du
micro-lot (meme garantie "ecrire puis committer" que le consumer Python).
"""

import argparse
import uuid

from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    DoubleType,
)


def get_event_schema():
    """Schema type des evenements, identique a celui lu par Silver."""
    return StructType([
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


def read_kafka_stream(spark, args):
    """Flux continu depuis le topic Kafka."""

    return (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap_servers)
        .option("subscribe", args.topic)
        .option("startingOffsets", args.starting_offsets)
        .option("failOnDataLoss", "false")
        .option("kafka.group.id", args.group_id)
        .option("maxOffsetsPerTrigger", args.max_offsets_per_trigger)
        .load()
    )


def build_envelope(raw):
    """Reconstruit l'enveloppe {"event": {...}, "_kafka": {...}}."""

    event = F.from_json(
        F.col("value").cast("string"),
        get_event_schema(),
        {"mode": "PERMISSIVE"},
    )

    return raw.select(
        event.alias("event"),
        F.struct(
            F.col("topic").alias("topic"),
            F.col("partition").alias("partition"),
            F.col("offset").alias("offset"),
        ).alias("_kafka"),
    )


def write_bronze_batch(spark, bronze_base_path, records):
    """Ecrit les lignes JSONL d'un micro-lot dans la partition du jour."""

    payload = "\n".join(records) + "\n"

    now = datetime.now(timezone.utc)
    directory = f"{bronze_base_path}/date={now.strftime('%Y-%m-%d')}"
    filename = f"events_{now.strftime('%H%M%S')}_{uuid.uuid4().hex}.jsonl"

    jvm = spark._jvm
    conf = spark._jsc.hadoopConfiguration()

    dir_path = jvm.org.apache.hadoop.fs.Path(directory)
    filesystem = dir_path.getFileSystem(conf)

    if not filesystem.exists(dir_path):
        filesystem.mkdirs(dir_path)

    temporary_path = jvm.org.apache.hadoop.fs.Path(
        f"{directory}/.{filename}.tmp"
    )
    final_path = jvm.org.apache.hadoop.fs.Path(f"{directory}/{filename}")

    stream = filesystem.create(temporary_path, True)

    try:
        content = jvm.org.apache.hadoop.io.Text(payload)
        stream.write(content.getBytes(), 0, content.getLength())
    finally:
        stream.close()

    # Le renommage HDFS est atomique : un arret brutal ne laisse
    # jamais de fichier .jsonl partiel dans Bronze.
    filesystem.rename(temporary_path, final_path)

    print(
        f"Micro-lot enregistre : {len(records)} evenements | {filename}",
        flush=True
    )


def process_batch(spark, bronze_base_path, batch_df, batch_id):
    records = batch_df.toJSON().collect()

    if not records:
        return

    write_bronze_batch(spark, bronze_base_path, records)


def parse_args():
    parser = argparse.ArgumentParser(
        description="Ingestion Kafka vers HDFS Bronze (Structured Streaming)"
    )
    parser.add_argument("--bootstrap-servers", default="kafka:19092")
    parser.add_argument("--topic", default="evenements_web")
    parser.add_argument("--group-id", default="hdfs-bronze-consumer")
    parser.add_argument(
        "--bronze-base-path",
        default="hdfs://namenode:9000/bronze/evenements_web"
    )
    parser.add_argument(
        "--checkpoint-path",
        default="hdfs://namenode:9000/checkpoints/bronze/evenements_web"
    )
    parser.add_argument("--starting-offsets", default="earliest")
    parser.add_argument("--max-offsets-per-trigger", type=int, default=10000)
    parser.add_argument("--trigger-interval", default="5 seconds")

    return parser.parse_args()


def main():
    args = parse_args()

    spark = (
        SparkSession.builder
        .appName("KafkaToBronzeStreaming")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    envelope = build_envelope(read_kafka_stream(spark, args))

    query = (
        envelope.writeStream
        .foreachBatch(
            lambda batch_df, batch_id: process_batch(
                spark, args.bronze_base_path, batch_df, batch_id
            )
        )
        .outputMode("append")
        .option("checkpointLocation", args.checkpoint_path)
        .trigger(processingTime=args.trigger_interval)
        .start()
    )

    print("Structured Streaming demarre", flush=True)
    print(f"Kafka       : {args.bootstrap_servers}", flush=True)
    print(f"Topic       : {args.topic}", flush=True)
    print(f"Groupe      : {args.group_id}", flush=True)
    print(f"Destination : {args.bronze_base_path}", flush=True)
    print(f"Checkpoint  : {args.checkpoint_path}", flush=True)

    query.awaitTermination()


if __name__ == "__main__":
    main()
