# Partie 3 — Analyses, Hudi et MLlib

La Partie 3 construit des analyses métier à partir des événements Silver :
indicateurs Gold, sessions, cohortes et prédiction d'achat.

## Code

- `parts/partie3-analytics/jobs/silver_to_gold.py` : fonctions de calcul partagées
  par les indicateurs journaliers, produits, catégories et funnel.
- `parts/partie3-analytics/jobs/gold_core_hudi.py` : écrit les quatre tables Gold
  principales en Hudi.
- `parts/partie3-analytics/jobs/gold_analytics_hudi.py` : écrit sessions et
  cohortes en Hudi.
- `parts/partie3-analytics/jobs/ml_purchase_prediction.py` : entraîne et évalue
  le modèle d'achat avec Spark MLlib.
- `parts/partie3-analytics/jobs/advanced_analytics/` : prototypes autonomes,
  démonstration Hudi et tests associés.
- `parts/partie3-analytics/jobs/experiments/` : expériences de modèles.
- `parts/partie3-analytics/tests/` : tests des fonctions Gold.

Les scripts directement sous `jobs/` sont utilisés par le pipeline Airflow. Les
versions autonomes et les prototypes sont regroupés sous `advanced_analytics/`
pour rendre leur statut distinct.

## Tests

Depuis la racine du dépôt :

```powershell
docker compose run --rm spark python -m unittest discover `
  -s /workspace/parts/partie3-analytics/tests -v

docker compose run --rm spark python -m unittest discover `
  -s /workspace/parts/partie3-analytics/jobs/advanced_analytics/tests -v
```

Les tests de Bronze vers Silver sont séparés dans
`parts/partie2-ingestion/tests/`.

## Sorties

Les tables analytiques et artefacts ML sont enregistrés dans HDFS. Les chemins
utilisés par Airflow sont construits avec `process_date`; ils sont décrits dans
`parts/partie4-orchestration/airflow/scripts/pipeline_utils.py`.

La validation historique détaillée, les métriques et les limites expérimentales
se trouvent dans le [rapport de validation](../../parts/partie3-analytics/jobs/advanced_analytics/validation_2026-11-27.md).

## Exécution du DAG

Le DAG `clickstream_pipeline` enchaîne Silver, Rejects, Gold Core, Gold Analytics,
ML et l'export PostgreSQL. Pour les commandes de démarrage et le paramètre de
date, consulter [la procédure complète](../operations/PROCEDURE_COMPLETE.md).
