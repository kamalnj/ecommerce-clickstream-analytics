@echo off
setlocal enabledelayedexpansion

echo ======================================================================
echo    ECOMMERCE CLICKSTREAM ANALYTICS - PIPELINE END-TO-END UNIFIE
echo    (Kafka -^> Bronze -^> Silver -^> Gold Hudi COW -^> MLlib cfg10+brand)
echo ======================================================================
echo.

:: 1. Verifier que Docker est demarre
docker info >nul 2>&1
if errorlevel 1 (
    echo [ERREUR] Docker n'est pas demarre. Lancez Docker Desktop puis recommencez.
    exit /b 1
)

:: 2. Recuperer la date du jour au format UTC (YYYY-MM-DD)
for /f "usebackq tokens=*" %%i in (`powershell -NoProfile -Command "(Get-Date).ToUniversalTime().ToString('yyyy-MM-dd')"`) do set TODAY=%%i
echo [INFO] Date d'ingestion (UTC) : %TODAY%
echo.

:: 3. Demarrage de la plateforme de base (Kafka, NameNode, DataNode, Kafka-UI)
echo ======================================================================
echo [1/8] Demarrage des services d'infrastructure (Kafka, HDFS)...
echo ======================================================================
docker compose up -d
if errorlevel 1 (
    echo [ERREUR] Echec lors du lancement de Docker Compose.
    exit /b 1
)

echo En attente de la disponibilite de HDFS et Kafka...
:wait_namenode
docker exec namenode hdfs dfsadmin -report >nul 2>&1
if errorlevel 1 (
    timeout /t 3 /nobreak >nul
    goto wait_namenode
)
echo [OK] HDFS et Kafka sont prets.
echo.

:: 4. Construction de l'image Docker Spark (si premiere execution)
echo ======================================================================
echo [2/8] Construction / verification de l'image Docker Spark...
echo ======================================================================
docker compose build spark
if errorlevel 1 (
    echo [ERREUR] Impossible de construire l'image Spark.
    exit /b 1
)
echo [OK] Image Spark prete.
echo.

:: 5. Envoi des 200 000 evenements dans Kafka via le producteur
echo ======================================================================
echo [3/8] Envoi des 200 000 evenements vers Kafka (topic evenements_web)...
echo ======================================================================
docker compose run --rm producteur
if errorlevel 1 (
    echo [ERREUR] Echec lors de la production des evenements Kafka.
    exit /b 1
)
echo [OK] Evenements envoyes avec succes a Kafka.
echo.

:: 6. Demarrage du consommateur Kafka vers HDFS Bronze
echo ======================================================================
echo [4/8] Demarrage du consommateur Kafka -^> HDFS Bronze...
echo ======================================================================
docker compose --profile consumer up -d consumer-hdfs
if errorlevel 1 (
    echo [ERREUR] Impossible de demarrer le consommateur HDFS.
    exit /b 1
)

echo Ingestion en cours dans HDFS (/bronze/evenements_web/date=%TODAY%/)...
echo En attente que le consommateur ait traite tous les messages Kafka...
:wait_consumer_lag
timeout /t 5 /nobreak >nul
powershell -NoProfile -Command "$res = docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group hdfs-bronze-consumer --describe 2>$null; if ($res -match 'evenements_web') { $lag = ($res | Select-String 'evenements_web' | ForEach-Object { [int]($_ -split '\s+')[5] } | Measure-Object -Sum).Sum; if ($lag -eq 0) { exit 0 } else { exit 1 } } else { exit 1 }"
if errorlevel 1 (
    goto wait_consumer_lag
)
echo [OK] Ingestion Bronze terminee (Lag Kafka = 0).
docker compose --profile consumer stop consumer-hdfs >nul 2>&1
echo.

:: 7. Execution du pipeline Bronze vers Silver
echo ======================================================================
echo [5/8] Execution du job Spark Bronze -^> Silver...
echo ======================================================================
docker compose run --rm spark spark-submit ^
  --master "local[*]" ^
  /app/jobs/bronze_to_silver.py ^
  --input "hdfs://namenode:9000/bronze/evenements_web/date=%TODAY%/*.jsonl" ^
  --silver-output "hdfs://namenode:9000/silver/evenements_web/date=%TODAY%" ^
  --rejects-output "hdfs://namenode:9000/rejects/evenements_web/date=%TODAY%"
if errorlevel 1 (
    echo [ERREUR] Echec du pipeline Bronze vers Silver.
    exit /b 1
)
echo [OK] Traitement Silver termine.
echo.

:: 8. Execution du pipeline Silver vers Gold Core (Apache Hudi COW)
echo ======================================================================
echo [6/8] Execution du job Spark Silver -^> Gold Core (Hudi COW)...
echo ======================================================================
docker compose run --rm spark spark-submit ^
  --master "local[*]" ^
  --packages org.apache.hudi:hudi-spark3.5-bundle_2.12:0.15.0 ^
  --conf spark.serializer=org.apache.spark.serializer.KryoSerializer ^
  --conf spark.sql.extensions=org.apache.spark.sql.hudi.HoodieSparkSessionExtension ^
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.hudi.catalog.HoodieCatalog ^
  /app/jobs/gold_core_hudi.py ^
  --input "hdfs://namenode:9000/silver/evenements_web/date=%TODAY%" ^
  --output-dir "hdfs://namenode:9000/gold/hudi/core"
if errorlevel 1 (
    echo [ERREUR] Echec du job Gold Core Hudi.
    exit /b 1
)
echo [OK] Gold Core Hudi termine.
echo.

:: 9. Execution du pipeline Silver vers Gold Analytics (Apache Hudi COW)
echo ======================================================================
echo [7/8] Execution du job Spark Silver -^> Gold Analytics (Hudi COW)...
echo ======================================================================
docker compose run --rm spark spark-submit ^
  --master "local[*]" ^
  --packages org.apache.hudi:hudi-spark3.5-bundle_2.12:0.15.0 ^
  --conf spark.serializer=org.apache.spark.serializer.KryoSerializer ^
  --conf spark.sql.extensions=org.apache.spark.sql.hudi.HoodieSparkSessionExtension ^
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.hudi.catalog.HoodieCatalog ^
  /app/jobs/gold_analytics_hudi.py ^
  --input "hdfs://namenode:9000/silver/evenements_web/date=%TODAY%" ^
  --output-dir "hdfs://namenode:9000/gold/hudi/analytics"
if errorlevel 1 (
    echo [ERREUR] Echec du job Gold Analytics Hudi.
    exit /b 1
)
echo [OK] Gold Analytics Hudi termine.
echo.

:: 10. Execution du pipeline MLlib (Logistic Regression cfg10 + brand)
echo ======================================================================
echo [8/8] Execution du job Spark MLlib (cfg10 + brand)...
echo ======================================================================
docker compose run --rm spark spark-submit ^
  --master "local[*]" ^
  /app/jobs/ml_purchase_prediction.py ^
  --input "hdfs://namenode:9000/silver/evenements_web/date=%TODAY%" ^
  --output-root "hdfs://namenode:9000/gold/ml" ^
  --model-version "v3.0-cfg10-brand"
if errorlevel 1 (
    echo [ERREUR] Echec du job MLlib.
    exit /b 1
)
echo [OK] Pipeline MLlib termine.
echo.

:: 11. Affichage final des sorties HDFS
echo ======================================================================
echo [SUCCES] Pipeline complet execute avec succes (Bronze -^> Gold -^> ML) !
echo ======================================================================
echo.
echo Sorties disponibles dans HDFS :
docker exec namenode hdfs dfs -ls /gold/hudi/core /gold/hudi/analytics /gold/ml
echo.
echo Pret pour l'orchestration Airflow.
echo ======================================================================

pause
