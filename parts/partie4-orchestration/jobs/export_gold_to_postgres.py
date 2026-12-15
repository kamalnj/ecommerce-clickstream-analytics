import argparse
import os
import uuid
from datetime import date

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


TABLES = [
    "daily_metrics",
    "product_performance",
    "category_performance",
    "conversion_metrics",
]


def export_tables(spark, process_date):

    base = (
        f"hdfs://namenode:9000/gold/airflow/"
        f"date={process_date}/core"
    )

    url = "jdbc:postgresql://analytics-postgres:5432/analytics"

    properties = {
        "user": "analytics_user",
        "password": os.environ["ANALYTICS_DB_PASSWORD"],
        "driver": "org.postgresql.Driver",
    }

    jvm = spark._jvm

    props = jvm.java.util.Properties()

    props.setProperty("user", properties["user"])
    props.setProperty("password", properties["password"])

    connection = jvm.org.postgresql.Driver().connect(
        url, props
    )

    statement = connection.createStatement()

    staging_tables = []
    exports = []

    try:
        for table in TABLES:

            print(f"Reading Hudi table: {table}", flush=True)

            df = spark.read.format("hudi").load(
                f"{base}/{table}"
            )

            columns = [
                c for c in df.columns
                if not c.startswith("_hoodie_")
            ]

            df = df.select(*columns).withColumn(
                "ingestion_date",
                F.lit(process_date).cast("date")
            )

            row_count = df.count()

            stage = (
                f"stage_{table}_{uuid.uuid4().hex[:8]}"
            )

            staging_tables.append(stage)

            df.coalesce(1).write.jdbc(
                url=url,
                table=f"public.{stage}",
                mode="errorifexists",
                properties=properties
            )

            result = statement.executeQuery(
                f'SELECT COUNT(*) FROM public."{stage}"'
            )

            result.next()
            postgres_count = result.getLong(1)
            result.close()

            if postgres_count != row_count:
                raise RuntimeError(
                    f"Row count mismatch for {table}"
                )

            exports.append({
                "table": table,
                "stage": stage,
                "columns": df.columns,
                "count": row_count
            })

            print(
                f"Validated {table}: {row_count} rows",
                flush=True
            )

        connection.setAutoCommit(False)

        try:
            statement.execute(
                "SELECT pg_advisory_xact_lock(20261211)"
            )

            for item in exports:

                table = item["table"]
                stage = item["stage"]

                cols = ", ".join(
                    f'"{c}"' for c in item["columns"]
                )

                statement.execute(f'''
                    CREATE TABLE IF NOT EXISTS public."{table}"
                    (LIKE public."{stage}" INCLUDING ALL)
                ''')

                statement.executeUpdate(f'''
                    DELETE FROM public."{table}"
                    WHERE ingestion_date = DATE '{process_date}'
                ''')

                inserted = statement.executeUpdate(f'''
                    INSERT INTO public."{table}" ({cols})
                    SELECT {cols}
                    FROM public."{stage}"
                ''')

                if inserted != item["count"]:
                    raise RuntimeError(
                        f"Insert count mismatch for {table}"
                    )

                print(
                    f"Exported {table}: {inserted} rows",
                    flush=True
                )

            connection.commit()

        except Exception:
            connection.rollback()
            raise

        print("Gold export completed successfully.", flush=True)

    finally:
        try:
            connection.setAutoCommit(True)

            for stage in staging_tables:
                statement.execute(
                    f'DROP TABLE IF EXISTS public."{stage}"'
                )

        finally:
            statement.close()
            connection.close()


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--process-date", required=True
    )

    args = parser.parse_args()

    process_date = date.fromisoformat(
        args.process_date
    ).isoformat()

    spark = (
        SparkSession.builder
        .appName("GoldToPostgres")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:
        export_tables(spark, process_date)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
