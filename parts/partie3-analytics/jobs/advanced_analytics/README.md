# Analyses avancees de la Partie 3

Ce sous-module contient des traitements analytiques autonomes, des prototypes
historiques et une demonstration Hudi. Il est distinct du pipeline principal
orchestré par Airflow.

## Emplacement

```text
parts/partie3-analytics/
├── jobs/
│   ├── silver_to_gold.py
│   ├── gold_core_hudi.py
│   ├── gold_analytics_hudi.py
│   ├── ml_purchase_prediction.py
│   ├── experiments/
│   └── advanced_analytics/
│       ├── gold_sessions_cohorts.py
│       ├── ml_purchase_prediction.py
│       ├── snapshot_analytics.py
│       ├── snapshot_verify.py
│       ├── hudi_upsert_demo.py
│       └── tests/
└── tests/
```

Les scripts directement sous `jobs/` sont les points d'entree utilises par le
DAG Airflow. Le dossier `advanced_analytics/` garde les analyses de soutenance,
les variantes historiques et leurs tests. Il ne contient pas des alias vers les
scripts du pipeline principal.

## Contenu

| Fichier | Fonction |
|---|---|
| `gold_sessions_cohorts.py` | Calcule et ecrit les sessions et cohortes en Hudi. |
| `ml_purchase_prediction.py` | Variante ML d'analyse des achats, avec features et evaluation. |
| `snapshot_analytics.py` | Prototype autonome des agregations, funnel, cohortes et ML initial. |
| `snapshot_verify.py` | Relit les sorties du prototype et verifie leur coherence. |
| `hudi_upsert_demo.py` | Demontre insert, mise a jour et commits Hudi sur une table de test. |
| `tests/` | Tests unitaires de ces traitements autonomes. |

## Execution

Executer les commandes depuis la racine du depot. Docker Desktop, les services
Kafka/HDFS requis, l'image Spark et une partition Silver existante doivent etre
disponibles. Remplacer la date exemple par une partition qui existe réellement.

```powershell
docker compose build spark
$silver = 'hdfs://namenode:9000/silver/airflow/date=YYYY-MM-DD'
$root = 'hdfs://namenode:9000/partie3-demo'
$jobs = '/workspace/parts/partie3-analytics/jobs/advanced_analytics'
```

Executer le prototype Parquet et verifier les sorties :

```powershell
docker compose run --rm spark spark-submit `
  --master 'local[2]' `
  "$jobs/snapshot_analytics.py" `
  --input $silver --output-root "$root/parquet"

docker compose run --rm spark spark-submit `
  --master 'local[2]' `
  "$jobs/snapshot_verify.py" `
  --output-root "$root/parquet"
```

La sortie doit etre une nouvelle racine. Le prototype refuse ou remplace certaines
sorties selon le mode choisi : ne pas reutiliser un chemin contenant des resultats
que l'on veut conserver.

Les tests :

```powershell
docker compose run --rm spark python -m unittest discover `
  -s /workspace/parts/partie3-analytics/jobs/advanced_analytics/tests -v
```

Les tests de la Partie 2 et les tests Gold partages se lancent séparément :

```powershell
docker compose run --rm spark python -m unittest discover `
  -s /workspace/parts/partie2-ingestion/tests -v

docker compose run --rm spark python -m unittest discover `
  -s /workspace/parts/partie3-analytics/tests -v
```

## Differences avec le pipeline principal

Le pipeline Airflow appelle les fichiers `gold_core_hudi.py`,
`gold_analytics_hudi.py` et `ml_purchase_prediction.py` à la racine de
`parts/partie3-analytics/jobs/`. Les modules `advanced_analytics/` servent à
l'analyse autonome, à l'experimentation et à la demonstration; choisir l'une ou
l'autre voie explicitement pour eviter de confondre les versions et les sorties.

Les donnees HDFS et les modeles generes ne doivent pas etre ajoutes a Git.
