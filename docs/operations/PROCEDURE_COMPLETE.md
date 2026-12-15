# Procédure complète — du démarrage à la visualisation

Ce guide décrit l'exécution de bout en bout du projet **E-commerce Clickstream Analytics**,
de l'ingestion des événements jusqu'au dashboard Superset.

> **Deux pistes coexistent** (elles lisent le même Bronze, sans se marcher dessus) :
>
> | Piste | Étapes | Sortie |
> |---|---|---|
> | Manuelle (Parties 1→3) | `run_pipeline.bat` ou commandes détaillées | `/gold/hudi`, `/gold/ml`, `/partie3` |
> | Orchestrée (Partie 4) | DAG Airflow `clickstream_pipeline` | `/silver/airflow`, `/gold/airflow`, PostgreSQL → Superset |

---

## Sommaire

0. [Prérequis](#0-prérequis)
1. [Démarrer l'infrastructure](#1-démarrer-linfrastructure-partie-1)
2. [Partie 1 — Produire les événements (Kafka)](#2-partie-1--produire-les-événements-dans-kafka)
3. [Partie 2 — Consommer Kafka → HDFS Bronze](#3-partie-2--consommer-kafka--hdfs-bronze)
4. [Parties 2/3 — Spark Bronze → Silver → Gold](#4-parties-23--spark-bronze--silver--gold-piste-manuelle)
5. [Partie 3 — Analyses avancées, Hudi et ML](#5-partie-3--analyses-avancées-hudi-et-ml)
6. [Partie 4 — Airflow + PostgreSQL](#6-partie-4--airflow--postgresql--superset)
7. [Partie 4 — Dashboard Superset](#7-partie-4--dashboard-superset-visualisation-finale)
8. [Récapitulatif du flux](#récapitulatif-du-flux)
9. [Commandes utiles et dépannage](#commandes-utiles-et-dépannage)

---

## 0. Prérequis

- **Docker Desktop démarré**, Git, Python 3.
- Terminal ouvert à la racine du projet :
  `c:\Users\user\Documents\Projets\ecommerce-clickstream-analytics`

---

## 1. Démarrer l'infrastructure (Partie 1)

```powershell
docker compose up -d
```

Démarre : `kafka`, `kafka-init` (crée le topic `evenements_web`, 3 partitions),
`kafka-ui`, `hdfs-permissions`, `namenode`, `datanode`.

Vérifier :

```powershell
docker compose ps -a
```

- Kafka UI → http://localhost:8080
- HDFS NameNode → http://localhost:9870

---

## 2. Partie 1 — Produire les événements dans Kafka

```powershell
docker compose run --rm producteur
```

Rejoue `parts/partie1-kafka/data/sample_200k.csv` vers le topic `evenements_web`. Résultat attendu :

```text
Envoyés : 200000 | Confirmés : 200000 | Erreurs : 0
```

Vérifier le topic :

```powershell
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic evenements_web
```

---

## 3. Partie 2 — Consommer Kafka → HDFS Bronze

L'ingestion continue est assurée par **Spark Structured Streaming**
(`parts/partie2-ingestion/jobs/kafka_to_bronze_streaming.py`) : `readStream` sur le topic
`evenements_web`, puis `writeStream` en `foreachBatch` vers HDFS Bronze.

> L'image `clickstream-spark:3.5.1` doit exister (`docker compose build spark`) :
> le service `consumer-hdfs` réutilise cette image.

```powershell
docker compose --profile consumer up -d consumer-hdfs
docker compose logs -f consumer-hdfs
```

Suivre le lag (attendre que les offsets du dernier micro-lot egalent la fin du topic) :

```powershell
# Dernier micro-lot termine par Spark (plus grand numero) :
docker exec namenode hdfs dfs -ls /checkpoints/bronze/evenements_web/commits
# Offsets atteints par ce micro-lot (remplacer N) :
docker exec namenode hdfs dfs -cat /checkpoints/bronze/evenements_web/offsets/N
# Fin du topic, a comparer partition par partition :
docker exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic evenements_web --time -1
```

Vérifier les données brutes :

```powershell
docker exec namenode hdfs dfs -ls -R /bronze/evenements_web
```

Quand le lag est à `0` :

```powershell
docker compose --profile consumer stop consumer-hdfs
```

> Les données arrivent dans `/bronze/evenements_web/date=YYYY-MM-DD/*.jsonl`
> (date d'ingestion = jour courant UTC).

---

## 4. Parties 2/3 — Spark Bronze → Silver → Gold (piste manuelle)

Construire l'image Spark (1ʳᵉ fois) :

```powershell
docker compose build spark
```

Tests unitaires, séparés par partie :

```powershell
docker compose run --rm spark python -m unittest discover -s /workspace/parts/partie2-ingestion/tests -v
docker compose run --rm spark python -m unittest discover -s /workspace/parts/partie3-analytics/tests -v
docker compose run --rm spark python -m unittest discover -s /workspace/parts/partie3-analytics/jobs/advanced_analytics/tests -v
```

**Bronze → Silver** (Silver en Apache Hudi COW) :

```powershell
docker compose run --rm spark spark-submit --master "local[2]" --packages org.apache.hudi:hudi-spark3.5-bundle_2.12:0.15.0 /workspace/parts/partie2-ingestion/jobs/bronze_to_silver.py --input "hdfs://namenode:9000/bronze/evenements_web/date=YYYY-MM-DD/*.jsonl" --silver-output "hdfs://namenode:9000/silver/evenements_web/date=YYYY-MM-DD" --rejects-output "hdfs://namenode:9000/rejects/evenements_web/date=YYYY-MM-DD"
```

**Silver → Gold** (4 tables analytiques) :

```powershell
docker compose run --rm spark spark-submit --master "local[2]" --packages org.apache.hudi:hudi-spark3.5-bundle_2.12:0.15.0 /workspace/parts/partie3-analytics/jobs/silver_to_gold.py --input "hdfs://namenode:9000/silver/evenements_web/date=YYYY-MM-DD" --output-dir "hdfs://namenode:9000/gold/evenements_web"
```

> **Raccourci** : `run_pipeline.bat` enchaîne automatiquement tout le pipeline
> (Kafka → Bronze → Silver → Gold Hudi COW → MLlib) :
>
> ```cmd
> .\run_pipeline.bat
> ```

---

## 5. Partie 3 — Analyses avancées, Hudi et ML

Sessions / cohortes / funnel / ML (sortie isolée sous `/partie3/`) :

```powershell
docker compose run --rm spark spark-submit --master "local[2]" /workspace/parts/partie3-analytics/jobs/advanced_analytics/snapshot_analytics.py --input "hdfs://namenode:9000/silver/evenements_web/date=YYYY-MM-DD" --output-root "hdfs://namenode:9000/partie3/parquet-v1"
```

Vérifier :

```powershell
docker exec namenode hdfs dfs -ls -R /partie3
```

---

## 6. Partie 4 — Airflow + PostgreSQL + Superset

**Démarrage complet** (génère les secrets dans `.env` à la racine, build, init Superset) :

```powershell
powershell -ExecutionPolicy Bypass -File .\start_analytics.ps1
```

| Service | Adresse | Identifiants |
|---|---|---|
| Airflow | http://localhost:8081 | `admin` / `AIRFLOW_ADMIN_PASSWORD` (dans `.env`) |
| Superset | http://localhost:8088 | compte créé via `fab create-admin` |
| HDFS | http://localhost:9870 | — |
| PostgreSQL analytique | `localhost:5434` | `analytics_user` / `ANALYTICS_DB_PASSWORD` |

**Traiter un lot Bronze** (remplacer la date par une partition `date=…` existante) :

```powershell
docker exec ecommerce-clickstream-analytics-airflow-scheduler-1 airflow dags unpause clickstream_pipeline
docker --% exec ecommerce-clickstream-analytics-airflow-scheduler-1 airflow dags trigger clickstream_pipeline --conf {\"process_date\":\"2026-12-01\"}
```

> ⚠️ **Sous PowerShell**, c'est la seule syntaxe qui fonctionne : `--%` juste après `docker`,
> et **pas** de quotes simples autour du JSON (sinon Airflow reçoit les `\"` et
> `json.loads` échoue avec `Expecting property name enclosed in double quotes`).
>
> Le DAG doit être **dépausé**, sinon le run reste bloqué en `queued`.
> `process_date` doit correspondre à un lot Bronze existant, sinon les tâches sont `skipped`.

**Vérifier l'export PostgreSQL** :

```powershell
docker exec clickstream-analytics-postgres psql -U postgres -d analytics -c "SELECT ingestion_date,total_events,total_purchases,purchase_value FROM daily_metrics;"
```

---

## 7. Partie 4 — Dashboard Superset (visualisation finale)

Créer le compte admin si nécessaire :

```powershell
docker exec -it clickstream-superset /app/.venv/bin/superset fab create-admin
```

Importer le dashboard (le dossier `exports` n'est pas monté → `docker cp` obligatoire) :

```powershell
docker cp parts/partie4-orchestration/superset/exports/clickstream_dashboard.zip clickstream-superset:/tmp/clickstream_dashboard.zip
docker exec clickstream-superset /app/.venv/bin/superset import-dashboards -p /tmp/clickstream_dashboard.zip -u admin
```

Renseigner le mot de passe de connexion :
**Settings → Database Connections → Clickstream Analytics → Edit**,
saisir `ANALYTICS_DB_PASSWORD` (depuis `.env`) → **Test Connection** → Save.

**Voir les graphiques** : http://localhost:8088 → **Dashboards → E-commerce Clickstream Analytics**
→ filtre **`Ingestion Date`** = lot le plus recent par defaut (modifiable).

---

## Récapitulatif du flux

```text
producer_flux.py ──> Kafka (evenements_web)
      └─> kafka_to_bronze_streaming.py (Structured Streaming) ──> HDFS /bronze/evenements_web/date=…
              └─> bronze_to_silver.py ──> /silver (Hudi COW) + /rejects
                          └─> silver_to_gold.py ──> /gold (daily/product/category/conversion)
                                  ├─ piste manuelle : /gold/hudi (Hudi COW), /gold/ml (MLlib)
                                  └─ piste Airflow (Partie 4) : /gold/airflow
                                          └─> export_gold_to_postgres.py ──> PostgreSQL (analytics)
                                                  └─> Superset (Dashboard)
```

---

## Commandes utiles et dépannage

| Besoin | Commande |
|---|---|
| État des conteneurs | `docker compose ps -a` |
| Logs d'un service | `docker compose logs -f <service>` |
| Suivi d'un run Airflow | `docker exec ecommerce-clickstream-analytics-airflow-scheduler-1 airflow tasks states-for-dag-run clickstream_pipeline <run_id>` |
| Contenu d'un dossier HDFS | `docker exec namenode hdfs dfs -ls -R /bronze/evenements_web` |
| Requête PostgreSQL | `docker exec clickstream-analytics-postgres psql -U postgres -d analytics -c "<SQL>"` |

**Points de vigilance**

- Un seul lot Bronze par **date d'ingestion** ; `process_date` doit pointer vers un lot existant.
- Réinitialisation totale (⚠️ **efface** Kafka/HDFS/volumes) : `docker compose down -v`.
  À ne jamais exécuter si l'on veut conserver les données.
- Le dossier `parts/partie4-orchestration/superset/exports` n'étant pas monté dans le conteneur, tout import de
  dashboard nécessite un `docker cp` au préalable.
