$ErrorActionPreference = "Stop"

Set-Location $PSScriptRoot

function Invoke-Docker {
    & docker @args

    if ($LASTEXITCODE -ne 0) {
        throw "Docker command failed with exit code $LASTEXITCODE"
    }
}

Write-Host "=== Clickstream Analytics Setup ===" -ForegroundColor Cyan

Invoke-Docker info --format "Docker engine ready"

New-Item -ItemType Directory -Force airflow/logs | Out-Null

if (-not (Test-Path "superset/.env.local")) {

    function New-LocalSecret {
        $bytes = New-Object byte[] 32
        $rng = [System.Security.Cryptography.RandomNumberGenerator]::Create()
        try {
            $rng.GetBytes($bytes)
        }
        finally {
            $rng.Dispose()
        }
        return [BitConverter]::ToString($bytes).Replace("-", "").ToLower()
    }

    @(
        "SUPERSET_SECRET_KEY=$(New-LocalSecret)"
        "ANALYTICS_DB_PASSWORD=$(New-LocalSecret)"
        "POSTGRES_ADMIN_PASSWORD=$(New-LocalSecret)"
        "SUPERSET_DB_PASSWORD=$(New-LocalSecret)"
        "AIRFLOW_DB_PASSWORD=$(New-LocalSecret)"
        "AIRFLOW_WEBSERVER_SECRET_KEY=$(New-LocalSecret)"
        "AIRFLOW_ADMIN_USERNAME=admin"
        "AIRFLOW_ADMIN_PASSWORD=$(New-LocalSecret)"
    ) | Set-Content "superset/.env.local" -Encoding ASCII

    Write-Host "Local configuration created." -ForegroundColor Green
}
else {
    Write-Host "Existing local configuration preserved."
}

$compose = @(
    "--env-file", "superset/.env.local",
    "-f", "docker-compose.yml",
    "-f", "docker-compose.kafka.yml",
    "-f", "docker-compose.airflow.yml",
    "-f", "docker-compose.spark.yml",
    "-f", "docker-compose.superset.yml"
)

Write-Host "[1/7] Starting Kafka and HDFS..." -ForegroundColor Cyan

Invoke-Docker compose -f docker-compose.yml -f docker-compose.kafka.yml up -d `
    kafka kafka-init namenode datanode

Write-Host "[2/7] Validating Compose configuration..." -ForegroundColor Cyan

Invoke-Docker compose @compose config --quiet

Write-Host "[3/7] Building required images..." -ForegroundColor Cyan

Invoke-Docker compose @compose --profile "*" build `
    producteur consumer-hdfs spark airflow-webserver

Invoke-Docker build -t clickstream-superset:6.0.0 ./superset

Write-Host "[4/7] Starting Airflow..." -ForegroundColor Cyan

Invoke-Docker compose @compose up -d `
    airflow-webserver airflow-scheduler

Write-Host "[5/7] Starting Analytics PostgreSQL..." -ForegroundColor Cyan

Invoke-Docker compose @compose up -d --wait analytics-postgres

Write-Host "[6/7] Initializing Superset..." -ForegroundColor Cyan

Invoke-Docker compose @compose run --rm superset superset db upgrade

Write-Host "Create a Superset admin account if none exists."
Write-Host "See README for the account creation command."

Invoke-Docker compose @compose run --rm superset superset init

Write-Host "[7/7] Starting Superset..." -ForegroundColor Cyan

Invoke-Docker compose @compose up -d superset

Invoke-Docker compose @compose ps -a

Write-Host ""
Write-Host "=== Setup completed ===" -ForegroundColor Green
Write-Host "Airflow:  http://localhost:8081"
Write-Host "Superset: http://localhost:8088"
Write-Host "HDFS:     http://localhost:9870"
Write-Host ""
Write-Host "No ingestion was triggered."
Write-Host "No persistent volume was deleted."
