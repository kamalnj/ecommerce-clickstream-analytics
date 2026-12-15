@echo off
setlocal enabledelayedexpansion

echo ======================================================================
echo    ECOMMERCE CLICKSTREAM ANALYTICS - PIPELINE END-TO-END UNIFIE
echo    Ingestion Kafka -^> Bronze, puis orchestration Airflow :
echo    Bronze -^> Silver -^> Gold Hudi COW -^> MLlib -^> PostgreSQL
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

:: Identifiant unique du run Airflow (horodatage UTC), pour suivre le run ensuite
for /f "usebackq tokens=*" %%i in (`powershell -NoProfile -Command "(Get-Date).ToUniversalTime().ToString('yyyyMMddTHHmmss')"`) do set RUNID=manual_bat_%%i
echo [INFO] Identifiant du run Airflow : %RUNID%
echo.

:: 3. Demarrage de la plateforme de base (Kafka, NameNode, DataNode, Kafka-UI)
echo ======================================================================
echo [1/6] Demarrage des services d'infrastructure (Kafka, HDFS)...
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

:: 4. Construction de l'image Spark utilisee par Airflow (clickstream-spark:3.5.1)
echo ======================================================================
echo [2/6] Construction / verification de l'image Spark (clickstream-spark:3.5.1)...
echo ======================================================================
docker compose --profile spark build spark
if errorlevel 1 (
    echo [ERREUR] Impossible de construire l'image Spark.
    exit /b 1
)
echo [OK] Image Spark prete.
echo.

:: 5. Envoi des 200 000 evenements dans Kafka via le producteur
echo ======================================================================
echo [3/6] Envoi des 200 000 evenements vers Kafka (topic evenements_web)...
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
echo [4/6] Demarrage du consommateur Kafka -^> HDFS Bronze...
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

:: 7. Verification / demarrage d'Airflow (orchestrateur unique du pipeline Spark)
::    Apres ce point, Silver/Gold/ML/PostgreSQL ne sont plus lances par le .bat
::    mais par le DAG clickstream_pipeline (airflow/scripts/pipeline_utils.py).
echo ======================================================================
echo [5/6] Verification / demarrage d'Airflow...
echo ======================================================================
docker exec ecommerce-clickstream-analytics-airflow-scheduler-1 airflow version >nul 2>&1
if not errorlevel 1 goto airflow_ready

echo [INFO] Airflow n'est pas demarre, lancement...
if not exist ".env" (
    echo [ERREUR] Fichier .env introuvable a la racine. Lancez start_analytics.ps1 d'abord.
    exit /b 1
)
docker compose up -d airflow-webserver airflow-scheduler
if errorlevel 1 (
    echo [ERREUR] Impossible de demarrer Airflow.
    exit /b 1
)

:airflow_ready
echo En attente que le scheduler Airflow soit pret...
:wait_airflow
docker exec ecommerce-clickstream-analytics-airflow-scheduler-1 airflow dags list >nul 2>&1
if errorlevel 1 (
    timeout /t 3 /nobreak >nul
    goto wait_airflow
)
echo [OK] Airflow est pret.
echo.

:: 8. Declenchement du DAG clickstream_pipeline + attente de la fin du run
echo ======================================================================
echo [6/6] Declenchement du DAG Airflow clickstream_pipeline (date=%TODAY%)...
echo ======================================================================
docker exec -e PROCESS_DATE=%TODAY% -e RUN_ID=%RUNID% ecommerce-clickstream-analytics-airflow-scheduler-1 python -c "import subprocess,os,json; subprocess.run(['airflow','dags','trigger','clickstream_pipeline','--run-id',os.environ['RUN_ID'],'--conf',json.dumps({'process_date':os.environ['PROCESS_DATE']})],check=True)"
if errorlevel 1 (
    echo [ERREUR] Impossible de declencher le DAG clickstream_pipeline.
    exit /b 1
)
echo [OK] DAG declenche (run %RUNID%).
echo Suivi : http://localhost:8081/dags/clickstream_pipeline
echo En attente de la fin du run...

set /a ATTEMPTS=0
:wait_dag_run
timeout /t 15 /nobreak >nul
set /a ATTEMPTS+=1
if %ATTEMPTS% GTR 480 (
    echo [ERREUR] Delai d'attente depasse pour le run %RUNID%.
    echo Consultez les logs : http://localhost:8081/dags/clickstream_pipeline
    exit /b 1
)
docker exec -e RUN_ID=%RUNID% ecommerce-clickstream-analytics-airflow-scheduler-1 python -c "import subprocess,os,json; runs=json.loads(subprocess.check_output(['airflow','dags','list-runs','-d','clickstream_pipeline','-o','json'])); st=next((r['state'] for r in runs if r['run_id']==os.environ['RUN_ID']),'pending'); print('RUN_STATE='+st); raise SystemExit({'success':0,'failed':2}.get(st,1))"
if errorlevel 2 (
    echo [ERREUR] Le DAG clickstream_pipeline a echoue (run %RUNID%).
    echo Consultez les logs : http://localhost:8081/dags/clickstream_pipeline
    pause
    exit /b 1
)
if errorlevel 1 goto wait_dag_run
echo [OK] DAG termine avec succes (run %RUNID%).
echo.

:: 9. Affichage final des sorties HDFS
echo ======================================================================
echo [SUCCES] Pipeline complet execute avec succes (Bronze -^> Gold -^> ML) !
echo ======================================================================
echo.
echo Sorties disponibles dans HDFS :
docker exec namenode hdfs dfs -ls /gold/airflow/date=%TODAY%/core /gold/airflow/date=%TODAY%/analytics /ml/airflow/date=%TODAY%
echo.
echo Donnees Gold exportees vers PostgreSQL (analytics-postgres) pour Superset.
echo ======================================================================

pause
