import subprocess

PROJECT_NAME = "ecommerce-clickstream-analytics"


def run_command(args):
    print("Executing:", args, flush=True)
    subprocess.run(args, check=True)


FAILURE_LOG = "/opt/airflow/logs/task_failures.jsonl"


def notify_failure(context):
    """on_failure_callback des DAGs : resume clair de l'echec dans les
    logs de la tache, et une ligne JSON par echec dans FAILURE_LOG
    (historique consultable meme apres nettoyage de l'interface)."""
    import json
    from datetime import datetime, timezone

    task_instance = context.get("task_instance")
    exception = context.get("exception")

    record = {
        "failed_at": datetime.now(timezone.utc).isoformat(),
        "dag_id": getattr(task_instance, "dag_id", None),
        "task_id": getattr(task_instance, "task_id", None),
        "run_id": context.get("run_id"),
        "try_number": getattr(task_instance, "try_number", None),
        "process_date": (context.get("params") or {}).get("process_date"),
        "error": repr(exception) if exception else None,
        "log_url": getattr(task_instance, "log_url", None),
    }

    print("=" * 60, flush=True)
    print("TASK FAILURE", flush=True)

    for key, value in record.items():
        print(f"  {key}: {value}", flush=True)

    print("=" * 60, flush=True)

    try:
        with open(FAILURE_LOG, "a", encoding="utf-8") as log:
            log.write(json.dumps(record) + "\n")
    except OSError as exc:
        print(f"Unable to write failure log: {exc}", flush=True)


def check_environment():
    run_command(["docker", "info"])
    run_command([
        "docker", "compose",
        "-p", PROJECT_NAME,
        "-f", "/project/docker-compose.yml",
        "--profile", "producteur",
        "--profile", "consumer",
        "--profile", "spark",
        "config", "--services"
    ])


if __name__ == "__main__":
    check_environment()

def check_infrastructure():
    run_command([
        "docker", "exec", "kafka",
        "/opt/kafka/bin/kafka-topics.sh",
        "--bootstrap-server", "kafka:19092",
        "--describe", "--topic", "evenements_web"
    ])

    report = subprocess.check_output([
        "docker", "exec", "namenode",
        "hdfs", "dfsadmin", "-report"
    ], text=True)

    print(report, flush=True)

    if "Live datanodes (1)" not in report:
        raise RuntimeError("Expected one active HDFS DataNode")

    print("Kafka and HDFS checks passed", flush=True)

def produce_events(limit=1000):
    if not isinstance(limit, int) or not 1 <= limit <= 200000:
        raise ValueError("Invalid event limit")

    command = [
        "docker", "run", "--rm",
        "--network", PROJECT_NAME + "_default",
        "--volumes-from",
        PROJECT_NAME + "-airflow-scheduler-1:ro",
        "-e", "KAFKA_BOOTSTRAP=kafka:19092",
        "producteur-kafka:latest",
        "--fichier", "/project/parts/partie1-kafka/data/sample_200k.csv",
        "--mode", "fixe",
        "--debit", "5000",
        "--limite", str(limit)
    ]

    result = subprocess.run(
        command,
        capture_output=True,
        text=True,
        timeout=600
    )

    print(result.stdout, flush=True)
    print(result.stderr, flush=True)

    result.check_returncode()

    expected = f"Confirmes : {limit}"
    output = result.stdout.replace("\u00e9", "e")

    if expected not in output or "Erreurs : 0" not in output:
        raise RuntimeError("Kafka delivery verification failed")

    print("Kafka production successful", flush=True)

# Consommateur Kafka -> Bronze : Spark Structured Streaming
# (parts/partie2-ingestion/jobs/kafka_to_bronze_streaming.py).
CONSUMER_CONTAINER = "consumer-hdfs"
CONSUMER_TOPIC = "evenements_web"
CONSUMER_CHECKPOINT = "/checkpoints/bronze/evenements_web"


def consumer_command():
    """Lance le consommateur comme run_spark_job : le code est lu via
    --volumes-from (chemins du conteneur Airflow), et non via un bind
    mount relatif de docker compose, qui serait resolu sur l'hote."""
    return [
        "docker", "run", "-d", "--rm",
        "--name", CONSUMER_CONTAINER,
        "--label", "project=clickstream-airflow",
        "--network", PROJECT_NAME + "_default",
        "--volumes-from",
        PROJECT_NAME + "-airflow-scheduler-1:ro",
        "-e", "HADOOP_CONF_DIR=/project/infrastructure/hadoop/config",
        "-e", "HADOOP_USER_NAME=hadoop",
        "clickstream-spark:3.5.1",
        "spark-submit",
        "--master", "local[2]",
        "--driver-memory", "2g",
        "--packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1",
        "/project/parts/partie2-ingestion/jobs/kafka_to_bronze_streaming.py",
        "--bootstrap-servers", "kafka:19092",
        "--topic", CONSUMER_TOPIC,
        "--group-id", "hdfs-bronze-consumer",
        "--bronze-base-path",
        "hdfs://namenode:9000/bronze/evenements_web",
        "--checkpoint-path",
        "hdfs://namenode:9000" + CONSUMER_CHECKPOINT,
        "--starting-offsets", "earliest"
    ]


def consumer_exists():
    result = subprocess.run(
        ["docker", "inspect", CONSUMER_CONTAINER],
        capture_output=True, text=True, timeout=30
    )

    return result.returncode == 0


def start_consumer():
    # Un consommateur deja present (lance a la main avec docker compose)
    # partagerait le meme checkpoint : on l'arrete proprement d'abord.
    if consumer_exists():
        print("Existing consumer found. Stopping it first.", flush=True)
        stop_consumer()

    run_command(consumer_command())

    print("Consumer started", flush=True)


def stop_consumer():
    if not consumer_exists():
        print("Consumer already stopped", flush=True)
        return

    subprocess.run(
        ["docker", "logs", "--tail", "50", CONSUMER_CONTAINER],
        timeout=30
    )

    run_command([
        "docker", "stop", "--time", "180",
        CONSUMER_CONTAINER
    ])

    # Sans effet si le conteneur a ete lance avec --rm.
    subprocess.run(
        ["docker", "rm", "-f", CONSUMER_CONTAINER],
        capture_output=True, text=True, timeout=30
    )

    print("Consumer stopped", flush=True)


def latest_checkpoint_batch(directory):
    """Numero du dernier micro-lot present dans un dossier du checkpoint
    Spark (offsets/ ou commits/), ou None s'il n'y en a aucun."""
    if not hdfs_exists(directory):
        return None

    listing = subprocess.check_output([
        "docker", "exec", "namenode",
        "hdfs", "dfs", "-ls", directory
    ], text=True, timeout=30)

    batches = [
        int(name)
        for name in (
            line.split()[-1].rsplit("/", 1)[-1]
            for line in listing.splitlines()
            if line.strip() and not line.startswith("Found")
        )
        if name.isdigit()
    ]

    return max(batches) if batches else None


def parse_checkpoint_offsets(content, topic=CONSUMER_TOPIC):
    """Fichier offsets/N d'un checkpoint Spark :
    ligne 1 'v1', ligne 2 metadonnees, puis un JSON par source,
    par exemple {"evenements_web": {"0": 120, "1": 98, "2": 101}}."""
    import json

    lines = [line for line in content.splitlines() if line.strip()]

    for line in lines[2:]:
        data = json.loads(line)

        if isinstance(data, dict) and topic in data:
            return {
                str(partition): int(offset)
                for partition, offset in data[topic].items()
            }

    raise RuntimeError("Topic missing from Spark checkpoint offsets")


def get_consumer_committed_offsets():
    """Offsets Kafka deja ecrits dans Bronze par le consommateur Spark.

    Spark Structured Streaming ne committe pas les offsets dans le
    groupe Kafka : il les garde dans son checkpoint. Un micro-lot N est
    termine quand commits/N existe ; offsets/N contient alors la
    position atteinte dans chaque partition."""
    batch = latest_checkpoint_batch(CONSUMER_CHECKPOINT + "/commits")

    if batch is None:
        return {}

    content = subprocess.check_output([
        "docker", "exec", "namenode",
        "hdfs", "dfs", "-cat",
        f"{CONSUMER_CHECKPOINT}/offsets/{batch}"
    ], text=True, timeout=30)

    return parse_checkpoint_offsets(content)


def compute_consumer_lag(end_offsets, committed):
    return {
        partition: end - committed.get(partition, 0)
        for partition, end in end_offsets.items()
    }


def wait_kafka_lag(timeout=600):
    import time

    deadline = time.monotonic() + timeout

    while time.monotonic() < deadline:
        end_offsets = get_kafka_offsets()
        committed = get_consumer_committed_offsets()
        lags = compute_consumer_lag(end_offsets, committed)

        total_lag = sum(lags.values())

        print(f"Consumer offsets: {committed}", flush=True)
        print(f"Total Kafka LAG: {total_lag}", flush=True)

        if any(lag < 0 for lag in lags.values()):
            raise RuntimeError(
                "Spark checkpoint is ahead of Kafka. "
                "Topic was probably reset: manual check required."
            )

        if total_lag == 0:
            print("Kafka ingestion completed", flush=True)
            return

        time.sleep(5)

    raise TimeoutError("Kafka ingestion timeout")

def check_ingestion_safety():
    from datetime import datetime, timezone

    result = subprocess.check_output([
        "docker", "exec", "kafka",
        "/opt/kafka/bin/kafka-get-offsets.sh",
        "--bootstrap-server", "kafka:19092",
        "--topic", "evenements_web",
        "--time", "-1"
    ], text=True, timeout=30)

    print(result, flush=True)

    offsets = {}

    for line in result.splitlines():
        parts = line.strip().split(":")

        if len(parts) == 3 and parts[0] == "evenements_web":
            offsets[int(parts[1])] = int(parts[2])

    if set(offsets) != {0, 1, 2}:
        raise RuntimeError("Unable to verify Kafka partitions")

    if any(offset != 0 for offset in offsets.values()):
        raise RuntimeError(
            "Kafka topic already contains events. "
            "Automatic replay blocked."
        )

    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    bronze_path = f"/bronze/evenements_web/date={today}"

    check = subprocess.run([
        "docker", "exec", "namenode",
        "hdfs", "dfs", "-test", "-e", bronze_path
    ], capture_output=True, text=True, timeout=30)

    if check.returncode == 0:
        raise RuntimeError("Bronze partition already exists")

    if check.returncode != 1 or check.stderr.strip():
        raise RuntimeError("Unable to verify Bronze partition")

    print("Ingestion safety checks passed", flush=True)

def run_spark_job(
    script,
    arguments,
    use_hudi=False,
    timeout=1800,
    use_postgres=False
):
    import uuid

    container_name = "airflow-spark-" + uuid.uuid4().hex[:12]

    command = [
        "docker", "run", "--rm",
        "--name", container_name,
        "--label", "project=clickstream-airflow",
        "--network", PROJECT_NAME + "_default",
        "--volumes-from",
        PROJECT_NAME + "-airflow-scheduler-1:ro",
        "-e", "HADOOP_CONF_DIR=/project/infrastructure/hadoop/config",
        "-e", "HADOOP_USER_NAME=hadoop",
        "clickstream-spark:3.5.1",
        "spark-submit",
        "--master", "local[2]",
        "--driver-memory", "2g",
        "--conf", "spark.sql.shuffle.partitions=4"
    ]

    packages = []

    if use_hudi:
        packages.append(
            "org.apache.hudi:hudi-spark3.5-bundle_2.12:0.15.0"
        )

    if use_postgres:
        import os

        if not os.environ.get("ANALYTICS_DB_PASSWORD"):
            raise RuntimeError(
                "ANALYTICS_DB_PASSWORD is missing"
            )

        image_index = command.index("clickstream-spark:3.5.1")

        command[image_index:image_index] = [
            "-e", "ANALYTICS_DB_PASSWORD"
        ]

        packages.append(
            "org.postgresql:postgresql:42.7.8"
        )

    if packages:
        command.extend([
            "--packages", ",".join(packages)
        ])

    if use_hudi:
        command.extend([
            "--conf",
            "spark.serializer=org.apache.spark.serializer.KryoSerializer",
            "--conf",
            "spark.sql.extensions=org.apache.spark.sql.hudi.HoodieSparkSessionExtension",
            "--conf",
            "spark.sql.catalog.spark_catalog=org.apache.spark.sql.hudi.catalog.HoodieCatalog"
        ])

    command.append("/project/parts/" + script)
    command.extend(arguments)

    print(f"Executing Spark job: {script}", flush=True)
    print(f"Spark container: {container_name}", flush=True)

    try:
        subprocess.run(
            command,
            check=True,
            timeout=timeout
        )

    except subprocess.TimeoutExpired as exc:
        print(f"Spark timeout after {timeout} seconds", flush=True)
        raise RuntimeError(f"Spark job timed out: {script}") from exc

    except subprocess.CalledProcessError as exc:
        print(f"Spark job failed: {script}", flush=True)
        print(f"Exit code: {exc.returncode}", flush=True)
        raise

    finally:
        try:
            cleanup = subprocess.run(
                ["docker", "rm", "-f", container_name],
                capture_output=True,
                text=True,
                timeout=30
            )

            if cleanup.returncode == 0:
                print("Spark container removed", flush=True)
            elif "No such container" in cleanup.stderr:
                print("Spark container already removed", flush=True)
            else:
                print(f"Cleanup warning: {cleanup.stderr}", flush=True)

        except Exception as exc:
            print(f"Cleanup error: {exc}", flush=True)

    print(f"Spark job completed: {script}", flush=True)

def get_pipeline_paths(process_date):
    from datetime import date

    if date.fromisoformat(process_date).isoformat() != process_date:
        raise ValueError("Invalid processing date")

    base = "hdfs://namenode:9000"

    return {
        "bronze": f"{base}/bronze/evenements_web/date={process_date}/*.jsonl",
        "silver": f"{base}/silver/airflow/date={process_date}",
        "rejects": f"{base}/rejects/airflow/date={process_date}",
        "gold_core": f"{base}/gold/airflow/date={process_date}/core",
        "gold_analytics": f"{base}/gold/airflow/date={process_date}/analytics",
        "ml": f"{base}/ml/airflow/date={process_date}"
    }


def hdfs_exists(path):
    result = subprocess.run([
        "docker", "exec", "namenode",
        "hdfs", "dfs", "-test", "-e", path
    ], capture_output=True, text=True, timeout=30)

    if result.returncode == 0:
        return True

    if result.returncode == 1 and not result.stderr.strip():
        return False

    raise RuntimeError(
        f"HDFS verification failed: {path}: {result.stderr}"
    )


def run_silver(process_date):
    paths = get_pipeline_paths(process_date)

    if hudi_table_completed(paths["silver"]):
        print("Silver already completed. Skipping.", flush=True)
        return

    if hdfs_exists(paths["silver"]):
        raise RuntimeError("Incomplete Silver output exists")

    run_spark_job("partie2-ingestion/jobs/silver_only.py", [
        "--input", paths["bronze"],
        "--silver-output", paths["silver"],
        "--rejects-output", paths["rejects"]
    ], use_hudi=True)

    if not hudi_table_completed(paths["silver"]):
        raise RuntimeError("Silver output validation failed")


def run_rejects(process_date):
    paths = get_pipeline_paths(process_date)

    if hdfs_exists(paths["rejects"] + "/_SUCCESS"):
        print("Rejects already completed. Skipping.", flush=True)
        return

    if hdfs_exists(paths["rejects"]):
        raise RuntimeError("Incomplete Rejects output exists")

    run_spark_job("partie2-ingestion/jobs/rejects_only.py", [
        "--input", paths["bronze"],
        "--silver-output", paths["silver"],
        "--rejects-output", paths["rejects"]
    ])

    if not hdfs_exists(paths["rejects"] + "/_SUCCESS"):
        raise RuntimeError("Rejects output validation failed")


def run_gold_core(process_date):
    paths = get_pipeline_paths(process_date)

    if not hudi_table_completed(paths["silver"]):
        raise RuntimeError("Silver Hudi table is missing")

    if gold_core_completed(process_date):
        print("Gold Core already completed. Skipping.", flush=True)
        return

    if hdfs_exists(paths["gold_core"]):
        raise RuntimeError("Incomplete Gold Core output exists")

    run_spark_job(
        "partie3-analytics/jobs/gold_core_hudi.py",
        [
            "--input", paths["silver"],
            "--output-dir", paths["gold_core"]
        ],
        use_hudi=True
    )

    if not gold_core_completed(process_date):
        raise RuntimeError("Gold Core validation failed")


def run_gold_analytics(process_date):
    paths = get_pipeline_paths(process_date)

    if not hudi_table_completed(paths["silver"]):
        raise RuntimeError("Silver Hudi table is missing")

    if gold_analytics_completed(process_date):
        print("Gold Analytics already completed. Skipping.", flush=True)
        return

    if hdfs_exists(paths["gold_analytics"]):
        raise RuntimeError("Incomplete Gold Analytics output exists")

    run_spark_job(
        "partie3-analytics/jobs/gold_analytics_hudi.py",
        [
            "--input", paths["silver"],
            "--output-dir", paths["gold_analytics"]
        ],
        use_hudi=True
    )

    if not gold_analytics_completed(process_date):
        raise RuntimeError("Gold Analytics validation failed")


def run_ml_training(process_date):
    paths = get_pipeline_paths(process_date)

    if not hudi_table_completed(paths["silver"]):
        raise RuntimeError("Silver Hudi table is missing")

    if ml_completed(process_date):
        print("ML already completed. Skipping.", flush=True)
        return

    if hdfs_exists(paths["ml"]):
        raise RuntimeError("Incomplete ML output exists")

    run_spark_job(
        "partie3-analytics/jobs/ml_purchase_prediction.py",
        [
            "--input", paths["silver"],
            "--output-root", paths["ml"],
            "--model-version", "v3.0-cfg10-brand",
            "--threshold", "0.075",
            "--top-n-brands", "50"
        ],
        use_hudi=True
    )

    if not ml_completed(process_date):
        raise RuntimeError("ML validation failed")

def validate_bronze(process_date):
    paths = get_pipeline_paths(process_date)

    run_command([
        "docker", "exec", "namenode",
        "hdfs", "dfs", "-ls", paths["bronze"]
    ])

    result = subprocess.check_output([
        "docker", "exec", "namenode",
        "hdfs", "dfs", "-cat", paths["bronze"]
    ], text=True, timeout=180)

    count = sum(1 for line in result.splitlines() if line.strip())

    if count == 0:
        raise RuntimeError("Bronze dataset is empty")

    print(f"Bronze events: {count}", flush=True)

    return count


def validate_silver_rejects(process_date):
    paths = get_pipeline_paths(process_date)

    if not hudi_table_completed(paths["silver"]):
        raise RuntimeError("Missing or incomplete silver output")

    if not hdfs_exists(paths["rejects"] + "/_SUCCESS"):
        raise RuntimeError("Missing or incomplete rejects output")

    for key in ["silver", "rejects"]:
        run_command([
            "docker", "exec", "namenode",
            "hdfs", "dfs", "-ls", paths[key]
        ])

    print("Silver and Rejects outputs validated", flush=True)


def validate_outputs(process_date):
    paths = get_pipeline_paths(process_date)

    core_tables = [
        "daily_metrics",
        "product_performance",
        "category_performance",
        "conversion_metrics"
    ]

    analytics_tables = [
        "sessions",
        "cohort_metrics"
    ]

    for table in core_tables:
        path = paths["gold_core"] + "/" + table

        if not hdfs_exists(path + "/.hoodie"):
            raise RuntimeError(f"Missing Hudi table: {table}")

        print(f"Gold Core OK: {table}", flush=True)

    for table in analytics_tables:
        path = paths["gold_analytics"] + "/" + table

        if not hdfs_exists(path + "/.hoodie"):
            raise RuntimeError(f"Missing Hudi table: {table}")

        print(f"Gold Analytics OK: {table}", flush=True)

    for artifact in ["model", "metrics", "predictions"]:
        path = paths["ml"] + "/" + artifact

        if not hdfs_exists(path):
            raise RuntimeError(f"Missing ML artifact: {artifact}")

        print(f"ML artifact OK: {artifact}", flush=True)

    print("Pipeline output structure validated", flush=True)


def hudi_table_completed(path):
    if not hdfs_exists(path + "/.hoodie/hoodie.properties"):
        return False

    result = subprocess.check_output([
        "docker", "exec", "namenode",
        "hdfs", "dfs", "-ls", path + "/.hoodie"
    ], text=True, timeout=30)

    return any(
        line.strip().endswith((".commit", ".replacecommit"))
        for line in result.splitlines()
    )


def gold_core_completed(process_date):
    paths = get_pipeline_paths(process_date)

    tables = [
        "daily_metrics",
        "product_performance",
        "category_performance",
        "conversion_metrics"
    ]

    return all(
        hudi_table_completed(paths["gold_core"] + "/" + table)
        for table in tables
    )


def gold_analytics_completed(process_date):
    paths = get_pipeline_paths(process_date)

    tables = ["sessions", "cohort_metrics"]

    return all(
        hudi_table_completed(paths["gold_analytics"] + "/" + table)
        for table in tables
    )


def ml_completed(process_date):
    paths = get_pipeline_paths(process_date)
    root = paths["ml"]

    required = [
        "/model/metadata/_SUCCESS",
        "/model/stages",
        "/metrics/_SUCCESS",
        "/predictions/_SUCCESS"
    ]

    return all(
        hdfs_exists(root + suffix)
        for suffix in required
    )



def bronze_fingerprint(process_date):
    import hashlib

    paths = get_pipeline_paths(process_date)

    result = subprocess.check_output([
        "docker", "exec", "namenode",
        "hdfs", "dfs", "-checksum", paths["bronze"]
    ], text=True, timeout=180)

    lines = sorted(
        line.strip()
        for line in result.splitlines()
        if line.strip()
    )

    if not lines:
        raise RuntimeError("No Bronze files found")

    fingerprint = hashlib.sha256(
        "\n".join(lines).encode("utf-8")
    ).hexdigest()

    print(f"Bronze fingerprint: {fingerprint}", flush=True)

    return fingerprint


def verify_bronze_fingerprint(process_date):
    paths = get_pipeline_paths(process_date)
    current = bronze_fingerprint(process_date)

    directory = (
        f"/airflow_metadata/date={process_date}"
    )

    manifest = directory + "/bronze.sha256"

    if hdfs_exists(manifest):
        saved = subprocess.check_output([
            "docker", "exec", "namenode",
            "hdfs", "dfs", "-cat", manifest
        ], text=True, timeout=30).strip()

        if current != saved:
            raise RuntimeError(
                "Bronze data changed. Pipeline blocked."
            )

        print("Bronze fingerprint verified.", flush=True)
        return current

    for key in [
        "silver", "rejects", "gold_core",
        "gold_analytics", "ml"
    ]:
        if hdfs_exists(paths[key]):
            raise RuntimeError(
                "Existing outputs without registered fingerprint. "
                "Manual validation required."
            )

    run_command([
        "docker", "exec", "namenode",
        "hdfs", "dfs", "-mkdir", "-p", directory
    ])

    subprocess.run([
        "docker", "exec", "-i", "namenode",
        "hdfs", "dfs", "-put", "-", manifest
    ], input=current + "\n", text=True,
       check=True, timeout=30)

    print("Bronze fingerprint registered.", flush=True)

    return current



def check_bronze_availability(process_date):
    from airflow.exceptions import AirflowSkipException

    get_pipeline_paths(process_date)

    root = "/bronze/evenements_web"
    partition = f"{root}/date={process_date}"

    if not hdfs_exists(root):
        raise RuntimeError("Bronze root directory is missing")

    if not hdfs_exists(partition):
        print(
            f"No Bronze partition for {process_date}",
            flush=True
        )

        raise AirflowSkipException(
            f"No Bronze data available for {process_date}"
        )

    print(
        f"Bronze partition available for {process_date}",
        flush=True
    )

    return True


def prepare_batch(start=20000, limit=20000):
    import csv
    import hashlib
    from itertools import islice
    from pathlib import Path

    if type(start) is not int or start < 0:
        raise ValueError("Invalid start position")

    if type(limit) is not int or not 1 <= limit <= 200000:
        raise ValueError("Invalid batch limit")

    source = Path("/project/parts/partie1-kafka/data/sample_200k.csv")

    if not source.is_file():
        raise RuntimeError("Source CSV not found")

    batch_dir = Path("/opt/airflow/logs/ingestion_batches")
    batch_dir.mkdir(parents=True, exist_ok=True)

    batch_path = batch_dir / f"batch_{start}_{limit}.csv"

    with source.open("r", encoding="utf-8-sig", newline="") as f:
        reader = csv.reader(f)
        header = next(reader)
        rows = list(islice(reader, start, start + limit))

    if len(rows) != limit:
        raise RuntimeError("Insufficient source events")

    if any(len(row) != len(header) for row in rows):
        raise RuntimeError("Invalid CSV row structure")

    with batch_path.open("x", encoding="utf-8", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(header)
        writer.writerows(rows)

    checksum = hashlib.sha256(batch_path.read_bytes()).hexdigest()

    print(f"Batch file: {batch_path}", flush=True)
    print(f"First source row: {start + 1}", flush=True)
    print(f"Last source row: {start + limit}", flush=True)
    print(f"Batch events: {len(rows)}", flush=True)
    print(f"Batch SHA-256: {checksum}", flush=True)

    return {
        "path": str(batch_path),
        "start": start,
        "limit": limit,
        "checksum": checksum
    }


def source_csv_fingerprint():
    import hashlib
    from pathlib import Path

    source = Path("/project/parts/partie1-kafka/data/sample_200k.csv")

    expected = (
        "0e40845202687ee24f05fbf52dfcde351"
        "3eeafa73c28fcc9190933be08b67b13"
    )

    if not source.is_file():
        raise RuntimeError("Source CSV not found")

    current = hashlib.sha256(source.read_bytes()).hexdigest()

    if current != expected:
        raise RuntimeError("Source CSV changed. Ingestion blocked.")

    print(f"Source SHA-256: {current}", flush=True)
    print("Source CSV integrity verified.", flush=True)

    return current


def initialize_ingestion_registry():
    import json

    fingerprint = source_csv_fingerprint()

    root = "/airflow_metadata/ingestion"
    manifest = root + "/source.json"

    if hdfs_exists(manifest):
        print("Existing ingestion registry preserved.", flush=True)
        return

    offsets = get_kafka_offsets()

    if offsets != {"0": 0, "1": 0, "2": 0}:
        raise RuntimeError(
            "Kafka contains historical offsets without a registry. "
            "Manual reconciliation required."
        )

    protected_paths = [
        "/bronze/evenements_web",
        root + "/batches",
        "/silver/airflow",
        "/rejects/airflow",
        "/gold/airflow",
        "/ml/airflow"
    ]

    for protected_path in protected_paths:
        if hdfs_exists(protected_path):
            entries = subprocess.check_output([
                "docker", "exec", "namenode",
                "hdfs", "dfs", "-ls", "-C", protected_path
            ], text=True, timeout=30)

            if entries.strip():
                raise RuntimeError(
                    "Existing data without ingestion registry: "
                    + protected_path
                )

    run_command([
        "docker", "exec", "namenode",
        "hdfs", "dfs", "-mkdir", "-p",
        root + "/batches"
    ])

    metadata = {
        "source": "sample_200k.csv",
        "source_sha256": fingerprint,
        "total_events": 200000,
        "initial_cursor": 0,
        "initial_kafka_offsets": offsets,
        "initialization": "fresh_installation",
        "historical_replay_events": 0
    }

    subprocess.run([
        "docker", "exec", "-i", "namenode",
        "hdfs", "dfs", "-put", "-", manifest
    ], input=json.dumps(metadata, indent=2) + "\n",
       text=True, check=True, timeout=30)

    print("Fresh ingestion registry initialized.", flush=True)
    print("Initial source cursor: 0", flush=True)


def read_hdfs_json(path):
    import json

    result = subprocess.check_output([
        "docker", "exec", "namenode",
        "hdfs", "dfs", "-cat", path
    ], text=True, timeout=30)

    return json.loads(result)


def get_ingestion_cursor():
    root = "/airflow_metadata/ingestion"

    source = read_hdfs_json(root + "/source.json")

    if source["source_sha256"] != source_csv_fingerprint():
        raise RuntimeError("Source fingerprint mismatch")

    cursor = source["initial_cursor"]

    result = subprocess.check_output([
        "docker", "exec", "namenode",
        "hdfs", "dfs", "-ls", root + "/batches"
    ], text=True, timeout=30)

    batches = []

    for line in result.splitlines():
        if line.strip().endswith(".json"):
            path = line.split()[-1]
            batches.append(read_hdfs_json(path))

    batches.sort(key=lambda batch: batch["start"])

    for batch in batches:
        if batch["status"] != "COMPLETED":
            raise RuntimeError(
                "Unresolved ingestion batch. Automatic replay blocked."
            )

        if batch["start"] != cursor:
            raise RuntimeError("Invalid ingestion cursor sequence")

        if type(batch["limit"]) is not int or batch["limit"] <= 0:
            raise RuntimeError("Invalid registered batch size")

        cursor += batch["limit"]

    if not 0 <= cursor <= source["total_events"]:
        raise RuntimeError("Invalid ingestion cursor")

    print(f"Current ingestion cursor: {cursor}", flush=True)

    print(
        f"Remaining source events: {source['total_events'] - cursor}",
        flush=True
    )

    return cursor


def get_kafka_offsets():
    result = subprocess.check_output([
        "docker", "exec", "kafka",
        "/opt/kafka/bin/kafka-get-offsets.sh",
        "--bootstrap-server", "kafka:19092",
        "--topic", "evenements_web",
        "--time", "-1"
    ], text=True, timeout=30)

    offsets = {}

    for line in result.splitlines():
        parts = line.strip().split(":")

        if len(parts) == 3 and parts[0] == "evenements_web":
            offsets[parts[1]] = int(parts[2])

    if set(offsets) != {"0", "1", "2"}:
        raise RuntimeError("Invalid Kafka partitions")

    print(f"Kafka offsets: {offsets}", flush=True)
    print(f"Total offsets: {sum(offsets.values())}", flush=True)

    return offsets


def verify_registered_kafka_offsets():
    root = "/airflow_metadata/ingestion"

    get_ingestion_cursor()

    source = read_hdfs_json(root + "/source.json")
    expected = source["initial_kafka_offsets"]

    result = subprocess.check_output([
        "docker", "exec", "namenode",
        "hdfs", "dfs", "-ls", root + "/batches"
    ], text=True, timeout=30)

    batches = []

    for line in result.splitlines():
        if line.strip().endswith(".json"):
            batches.append(
                read_hdfs_json(line.split()[-1])
            )

    batches.sort(key=lambda batch: batch["start"])

    for batch in batches:
        if batch["status"] != "COMPLETED":
            raise RuntimeError("Unresolved ingestion batch")

        expected = batch["offsets_after"]

    current = get_kafka_offsets()

    if current != expected:
        raise RuntimeError(
            "Unexpected Kafka offsets. Ingestion blocked."
        )

    print("Registered Kafka offsets verified.", flush=True)

    return current


def acquire_ingestion_lock():
    import json
    import uuid
    from datetime import datetime, timezone

    lock_path = "/airflow_metadata/ingestion/ingestion.lock"

    run_command([
        "docker", "exec", "namenode",
        "hdfs", "dfs", "-mkdir", "-p",
        "/airflow_metadata/ingestion"
    ])

    token = uuid.uuid4().hex

    metadata = {
        "token": token,
        "created_at": datetime.now(timezone.utc).isoformat()
    }

    result = subprocess.run([
        "docker", "exec", "-i", "namenode",
        "hdfs", "dfs", "-put", "-", lock_path
    ], input=json.dumps(metadata),
       capture_output=True, text=True, timeout=30)

    if result.returncode != 0:
        raise RuntimeError(
            "Unable to acquire ingestion lock: " + result.stderr
        )

    print("Ingestion lock acquired.", flush=True)

    return token


def release_ingestion_lock(token):
    lock_path = "/airflow_metadata/ingestion/ingestion.lock"

    metadata = read_hdfs_json(lock_path)

    if metadata["token"] != token:
        raise RuntimeError("Invalid ingestion lock owner")

    run_command([
        "docker", "exec", "namenode",
        "hdfs", "dfs", "-rm", lock_path
    ])

    print("Ingestion lock released.", flush=True)


def register_batch_in_progress(batch, offsets, token):
    import json
    import hashlib
    from pathlib import Path
    from datetime import datetime, timezone

    root = "/airflow_metadata/ingestion"

    lock = read_hdfs_json(root + "/ingestion.lock")

    if lock["token"] != token:
        raise RuntimeError("Invalid ingestion lock owner")

    cursor = get_ingestion_cursor()

    if batch["start"] != cursor:
        raise RuntimeError("Batch does not match current cursor")

    if verify_registered_kafka_offsets() != offsets:
        raise RuntimeError("Kafka offsets changed")

    source = read_hdfs_json(root + "/source.json")

    if batch["start"] + batch["limit"] > source["total_events"]:
        raise RuntimeError("Batch exceeds source size")

    batch_file = Path(batch["path"])

    checksum = hashlib.sha256(batch_file.read_bytes()).hexdigest()

    if checksum != batch["checksum"]:
        raise RuntimeError("Batch checksum mismatch")

    batch_id = f"batch_{batch['start']}_{batch['limit']}"

    path = root + "/batches/" + batch_id + ".json"

    metadata = {
        "batch_id": batch_id,
        "start": batch["start"],
        "limit": batch["limit"],
        "checksum": checksum,
        "source_sha256": source["source_sha256"],
        "offsets_before": offsets,
        "status": "IN_PROGRESS",
        "started_at": datetime.now(timezone.utc).isoformat(),
        "ingestion_date": datetime.now(timezone.utc).strftime("%Y-%m-%d"),
        "lock_token": token
    }

    subprocess.run([
        "docker", "exec", "-i", "namenode",
        "hdfs", "dfs", "-put", "-", path
    ], input=json.dumps(metadata, indent=2) + "\n",
       text=True, check=True, timeout=30)

    print(f"Batch registered: {batch_id}", flush=True)
    print("Batch status: IN_PROGRESS", flush=True)

    return path


def produce_batch(batch, registry_path, token):
    import re
    import uuid
    import hashlib
    from pathlib import Path

    root = "/airflow_metadata/ingestion"

    lock = read_hdfs_json(root + "/ingestion.lock")
    metadata = read_hdfs_json(registry_path)

    if lock["token"] != token:
        raise RuntimeError("Invalid lock owner")

    if metadata["lock_token"] != token:
        raise RuntimeError("Invalid batch owner")

    if metadata["status"] != "IN_PROGRESS":
        raise RuntimeError("Batch is not IN_PROGRESS")

    source_csv_fingerprint()

    batch_path = Path(batch["path"])

    checksum = hashlib.sha256(
        batch_path.read_bytes()
    ).hexdigest()

    if checksum != metadata["checksum"]:
        raise RuntimeError("Batch checksum mismatch")

    if batch["limit"] != metadata["limit"]:
        raise RuntimeError("Batch size mismatch")

    before = get_kafka_offsets()

    if before != metadata["offsets_before"]:
        raise RuntimeError("Unexpected Kafka offsets before production")

    container_name = "airflow-producer-" + uuid.uuid4().hex[:12]

    command = [
        "docker", "run", "--rm",
        "--name", container_name,
        "--label", "project=clickstream-airflow",
        "--network", PROJECT_NAME + "_default",
        "--volumes-from",
        PROJECT_NAME + "-airflow-scheduler-1:ro",
        "-e", "KAFKA_BOOTSTRAP=kafka:19092",
        "producteur-kafka:latest",
        "--fichier", str(batch_path),
        "--mode", "fixe",
        "--debit", "5000",
        "--limite", str(batch["limit"])
    ]

    try:
        result = subprocess.run(
            command,
            capture_output=True,
            text=True,
            timeout=600,
            check=True
        )

        print(result.stdout, flush=True)
        print(result.stderr, flush=True)

        output = result.stdout.replace("\u00e9", "e")

        match = re.search(
            r"Envoyes\s*:\s*(\d+)\s*\|\s*Confirmes\s*:\s*(\d+)\s*\|\s*Erreurs\s*:\s*(\d+)",
            output
        )

        if not match:
            raise RuntimeError("Producer report not found")

        sent, confirmed, errors = map(int, match.groups())

        if sent != batch["limit"]:
            raise RuntimeError("Unexpected sent event count")

        if confirmed != batch["limit"] or errors != 0:
            raise RuntimeError("Kafka delivery verification failed")

        after = get_kafka_offsets()

        if any(after[p] < before[p] for p in before):
            raise RuntimeError("Kafka offsets decreased")

        produced = sum(
            after[p] - before[p] for p in before
        )

        if produced != batch["limit"]:
            raise RuntimeError("Kafka offset delta mismatch")

        print(f"Produced events: {produced}", flush=True)
        print("Kafka batch production verified.", flush=True)

        return after

    finally:
        subprocess.run(
            ["docker", "rm", "-f", container_name],
            capture_output=True,
            text=True,
            timeout=30
        )


def validate_ingested_batch(registry_path, offsets_after, token):
    from datetime import datetime, timezone

    root = "/airflow_metadata/ingestion"

    lock = read_hdfs_json(root + "/ingestion.lock")
    metadata = read_hdfs_json(registry_path)

    if lock["token"] != token:
        raise RuntimeError("Invalid lock owner")

    if metadata["lock_token"] != token:
        raise RuntimeError("Invalid batch owner")

    if metadata["status"] != "IN_PROGRESS":
        raise RuntimeError("Invalid batch status")

    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")

    if today != metadata["ingestion_date"]:
        raise RuntimeError("Ingestion crossed UTC midnight")

    current_offsets = get_kafka_offsets()

    if current_offsets != offsets_after:
        raise RuntimeError("Kafka offsets changed after production")

    before = metadata["offsets_before"]

    if any(current_offsets[p] < before[p] for p in before):
        raise RuntimeError("Kafka offsets decreased")

    produced = sum(
        current_offsets[p] - before[p]
        for p in before
    )

    if produced != metadata["limit"]:
        raise RuntimeError("Unexpected Kafka event count")

    wait_kafka_lag(timeout=60)

    bronze_count = validate_bronze(
        metadata["ingestion_date"]
    )

    if bronze_count != metadata["limit"]:
        raise RuntimeError(
            f"Bronze count mismatch: "
            f"expected {metadata['limit']}, got {bronze_count}"
        )

    print(f"Kafka events: {produced}", flush=True)
    print(f"Bronze events: {bronze_count}", flush=True)
    print("Ingested batch successfully validated.", flush=True)

    return bronze_count


def complete_ingestion_batch(registry_path, offsets_after, token):
    import json
    from datetime import datetime, timezone

    bronze_count = validate_ingested_batch(
        registry_path,
        offsets_after,
        token
    )

    metadata = read_hdfs_json(registry_path)

    metadata.update({
        "status": "COMPLETED",
        "offsets_after": offsets_after,
        "bronze_count": bronze_count,
        "completed_at": datetime.now(timezone.utc).isoformat()
    })

    subprocess.run([
        "docker", "exec", "-i", "namenode",
        "hdfs", "dfs", "-put", "-f", "-", registry_path
    ], input=json.dumps(metadata, indent=2) + "\n",
       text=True, check=True, timeout=30)

    saved = read_hdfs_json(registry_path)

    if saved != metadata:
        raise RuntimeError("Batch registry verification failed")

    print(f"Batch completed: {metadata['batch_id']}", flush=True)
    print("Batch status: COMPLETED", flush=True)

    cursor = get_ingestion_cursor()

    print(f"New ingestion cursor: {cursor}", flush=True)

    return cursor


def run_ingestion(limit=20000):
    import csv
    import hashlib
    from pathlib import Path
    from datetime import datetime, timezone

    if type(limit) is not int or not 1 <= limit <= 200000:
        raise ValueError("Invalid ingestion limit")

    token = acquire_ingestion_lock()

    consumer_started = False

    try:
        check_environment()
        check_infrastructure()

        initialize_ingestion_registry()

        cursor = get_ingestion_cursor()
        offsets_before = verify_registered_kafka_offsets()

        if cursor + limit > 200000:
            raise RuntimeError("Insufficient remaining events")

        if cursor == 0 and offsets_before == {
            "0": 0, "1": 0, "2": 0
        }:
            print(
                "Fresh ingestion: no previous Kafka lag to drain.",
                flush=True
            )
        else:
            wait_kafka_lag(timeout=60)

        now = datetime.now(timezone.utc)
        today = now.strftime("%Y-%m-%d")

        if now.hour == 23:
            raise RuntimeError(
                "Ingestion blocked near UTC midnight"
            )

        bronze_path = f"/bronze/evenements_web/date={today}"

        if hdfs_exists(bronze_path):
            raise RuntimeError(
                "Today's Bronze partition already exists"
            )

        paths = get_pipeline_paths(today)

        for name in [
            "silver", "rejects", "gold_core",
            "gold_analytics", "ml"
        ]:
            if hdfs_exists(paths[name]):
                raise RuntimeError(
                    "Today's processing outputs already exist"
                )

        batch_path = Path(
            f"/opt/airflow/logs/ingestion_batches/batch_{cursor}_{limit}.csv"
        )

        if batch_path.exists():
            source = Path("/project/parts/partie1-kafka/data/sample_200k.csv")

            from itertools import islice

            with source.open(
                encoding="utf-8-sig", newline=""
            ) as f:
                reader = csv.reader(f)
                header = next(reader)
                expected = [header] + list(
                    islice(reader, cursor, cursor + limit)
                )

            with batch_path.open(
                encoding="utf-8", newline=""
            ) as f:
                actual = list(csv.reader(f))

            if len(expected) != limit + 1 or actual != expected:
                raise RuntimeError("Existing batch CSV mismatch")

            batch = {
                "path": str(batch_path),
                "start": cursor,
                "limit": limit,
                "checksum": hashlib.sha256(
                    batch_path.read_bytes()
                ).hexdigest()
            }

            print("Existing batch verified.", flush=True)

        else:
            batch = prepare_batch(cursor, limit)

        registry_path = register_batch_in_progress(
            batch, offsets_before, token
        )

        consumer_started = True
        start_consumer()

        offsets_after = produce_batch(
            batch, registry_path, token
        )

        wait_kafka_lag(timeout=600)

        stop_consumer()
        consumer_started = False

        new_cursor = complete_ingestion_batch(
            registry_path, offsets_after, token
        )

        print("Kafka ingestion completed successfully.", flush=True)

        return new_cursor

    finally:
        try:
            if consumer_started:
                stop_consumer()
        finally:
            release_ingestion_lock(token)


def verify_final_bronze_fingerprint(process_date):
    get_pipeline_paths(process_date)

    manifest = (
        f"/airflow_metadata/date={process_date}/bronze.sha256"
    )

    if not hdfs_exists(manifest):
        raise RuntimeError(
            "Initial Bronze fingerprint is missing"
        )

    saved = subprocess.check_output([
        "docker", "exec", "namenode",
        "hdfs", "dfs", "-cat", manifest
    ], text=True, timeout=30).strip()

    current = bronze_fingerprint(process_date)

    print(f"Initial fingerprint: {saved}", flush=True)
    print(f"Final fingerprint:   {current}", flush=True)

    if current != saved:
        raise RuntimeError(
            "Bronze data changed during pipeline execution"
        )

    print(
        "Final Bronze fingerprint verified successfully.",
        flush=True
    )

    return current


def run_gold_export(process_date):
    get_pipeline_paths(process_date)

    if not gold_core_completed(process_date):
        raise RuntimeError("Gold Core outputs are incomplete")

    verify_final_bronze_fingerprint(process_date)

    run_spark_job(
        "partie4-orchestration/jobs/export_gold_to_postgres.py",
        ["--process-date", process_date],
        use_hudi=True,
        use_postgres=True,
        timeout=1800
    )

    print(
        f"Gold export completed for {process_date}",
        flush=True
    )
