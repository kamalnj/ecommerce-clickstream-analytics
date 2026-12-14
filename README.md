# Projet Big Data IL-02 — Parcours client e-commerce

Projet de Big Data consacré à l'analyse du parcours client e-commerce à travers une architecture distribuée basée sur Apache Kafka, Hadoop HDFS, Apache Spark, Parquet et Apache Hudi, avec des analyses avancées et un modèle prédictif utilisant MLlib.

## Architecture du projet

Le projet s'appuie sur une architecture Médaillon : Bronze (données brutes), Silver (données nettoyées) et Gold (indicateurs analytiques).

```text
CSV -> Producteur Python -> Kafka -> Consommateur -> HDFS Bronze (JSONL)
                                                       |
                                                 Spark Silver
                                                   /        \
                                              Rejects      Silver (Parquet)
                                                              |
                       +--------------------------------------+--------------------+
                       |                                      |                    |
                 Gold Core Hudi                      Gold Analytics Hudi     MLlib v3
                 4 tables partagées                  Sessions, cohortes      model, metrics,
                                                                              predictions
                       |                                      |                    |
                       +-------------------------- HDFS --------------------------+
                                               Consommation analytique
```

Le prototype historique Parquet/Hudi sous `/partie3/` est distinct du pipeline collectif. L'orchestration Airflow/Superset est une étape d'intégration ; elle n'est pas fournie sur cette révision de `dev`.

### Repères dans le dépôt

| Partie | Emplacement principal |
|---|---|
| 1 — Kamal : producteur et Kafka | [`producer_flux.py`](producer_flux.py), [`docker-compose.yml`](docker-compose.yml) |
| 2 — Anass : ingestion Bronze et Silver | [`consumer/`](consumer/), [`hadoop/`](hadoop/), [`bronze_to_silver.py`](spark/jobs/bronze_to_silver.py) |
| Agrégations Gold communes | [`silver_to_gold.py`](spark/jobs/silver_to_gold.py), [`gold_core_hudi.py`](spark/jobs/gold_core_hudi.py) |
| 3 — Akram : Spark SQL, Hudi, MLlib | [`spark/jobs/partie3_spark_mllib/`](spark/jobs/partie3_spark_mllib/) |
| Pipeline collectif | [`run_pipeline.bat`](run_pipeline.bat), [`spark/Dockerfile`](spark/Dockerfile) |

## Environnement technique

| Technologie | Version / utilisation |
|---|---|
| Apache Kafka | 3.8.0 |
| Hadoop HDFS | 3.5.0 |
| Apache Spark | 3.5.1 |
| PySpark | 3.5.1 |
| Python | 3.11 |
| Java | 17 |
| Apache Hudi | 0.15.0 |
| Docker | Conteneurisation de l'environnement |

## Démarrage rapide

### Pipeline principal Bronze → Silver → Gold

Pour une nouvelle exécution complète, `run_pipeline.bat` rejoue le producteur, reconstruit Silver, écrit Gold Hudi et entraîne le modèle MLlib. Ne pas le relancer pour une simple démonstration sur des données déjà ingérées ; les sorties Silver existantes peuvent bloquer l'exécution et les artefacts ML peuvent être écrasés.

```cmd
.\run_pipeline.bat
```


---

# Partie 1 — Collecte des événements, Python et Kafka

**Responsable : Kamal Ennaji**

## 1. Démarrer la plateforme

```bash
docker compose up -d
```

Cette commande démarre les services définis dans Docker Compose, notamment Kafka et les services associés.

Interface web :

http://localhost:8080

Le démarrage de la plateforme ne déclenche pas automatiquement l'envoi des événements.

## 2. Envoyer les événements

```bash
docker compose run --rm producteur
```

Le producteur rejoue l'échantillon de données :

`echantillon/sample_200k.csv`

Résultat attendu :

```text
Envoyés : 200000 | Confirmés : 200000 | Erreurs : 0
```

> Ne pas relancer le producteur si l'échantillon a déjà été envoyé au topic, sauf si un nouveau scénario de test est prévu.

Kafka conserve les messages et un nouvel envoi peut produire des doublons.

## 3. Autres options du producteur

```bash
docker compose run --rm producteur --fichier /donnees/sample_200k.csv --mode fixe --debit 1000 --limite 20000
```

## 4. Contrat de données Kafka

Topic : `evenements_web`

- 3 partitions
- Clé : `user_session`
- Valeur : JSON

| Champ | Type | Description |
|---|---|---|
| `event_time` | string | Date et heure de l'événement |
| `event_type` | string | view, cart ou purchase |
| `product_id` | long | Identifiant produit |
| `category_id` | long | Identifiant catégorie |
| `category_code` | string | Code catégorie, peut être NULL |
| `brand` | string | Marque, peut être NULL |
| `price` | double | Prix associé à l'événement |
| `user_id` | long | Identifiant utilisateur |
| `user_session` | string | Identifiant de session |

Adresse Kafka :

- Depuis l'hôte : `localhost:9092`
- Depuis les conteneurs Docker : selon la configuration du réseau Kafka, notamment `kafka:19092`.

## 5. Données

Le dataset complet n'est pas versionné dans Git.

Un échantillon de 200 000 événements est disponible :

`echantillon/sample_200k.csv`

Les autres membres peuvent utiliser cet échantillon sans télécharger le dataset complet.

## 6. Réinitialisation de la plateforme

```bash
docker compose down -v
```

> Attention : cette commande supprime les volumes associés aux services Docker concernés. Elle peut entraîner la perte des données Kafka, HDFS ou autres données persistées selon la configuration des volumes.

---

# Partie 2 — Ingestion HDFS Bronze et traitement Spark Silver

**Responsable : Anass El Rhattas**

Cette partie consiste à ingérer les événements Kafka dans HDFS Bronze, puis à transformer et nettoyer les données avec Spark pour produire Silver et Rejects.

## 1. Démarrer le consommateur Kafka → HDFS

Activer le profil `consumer` :

```bash
docker compose --profile consumer up -d consumer-hdfs
```

Consulter les logs :

```bash
docker compose logs -f consumer-hdfs
```

Le consommateur lit les événements Kafka et les stocke dans HDFS Bronze.

## 2. Suivre le Consumer Group Kafka

```bash
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group hdfs-bronze-consumer --describe
```

Cette commande permet de vérifier les offsets, les partitions et le lag du consommateur.

## 3. Vérifier les données Bronze

Les événements bruts sont stockés au format JSONL dans :

```text
/bronze/evenements_web/date=YYYY-MM-DD/
```

Afficher les fichiers :

```bash
docker exec namenode hdfs dfs -ls -R /bronze/evenements_web
```

Attendre que les événements souhaités soient ingérés et que les fichiers soient prêts avant de lancer les transformations Spark.

## 4. Construire l'image Spark

Lors de la première utilisation ou après modification des dépendances :

```bash
docker compose build spark
```

## 5. Exécuter les tests unitaires Bronze → Silver

```bash
docker compose run --rm spark python -m unittest discover -s /app/tests -v
```

## 6. Exécuter le pipeline Bronze → Silver

```bash
docker compose run --rm spark spark-submit --master "local[2]" /app/jobs/bronze_to_silver.py --input "hdfs://namenode:9000/bronze/evenements_web/*/*.jsonl" --silver-output "hdfs://namenode:9000/silver/evenements_web/date=YYYY-MM-DD" --rejects-output "hdfs://namenode:9000/rejects/evenements_web/date=YYYY-MM-DD"
```

Remplacer `YYYY-MM-DD` par la date de traitement souhaitée.

Vérifier que les chemins de sortie ne sont pas déjà présents avant le lancement.

## 7. Vérifier les résultats

Bronze :

```bash
docker exec namenode hdfs dfs -ls -R /bronze/evenements_web
```

Silver :

```bash
docker exec namenode hdfs dfs -ls -R /silver/evenements_web
```

Rejects :

```bash
docker exec namenode hdfs dfs -ls -R /rejects/evenements_web
```

Les données Silver et Rejects sont enregistrées au format Parquet.

---

# Agrégations communes — Traitement analytique Spark Gold (version Parquet historique)

La couche Gold transforme les données Silver en tables analytiques destinées à la visualisation, à l'analyse du comportement utilisateur et au décisionnel.

Cette version historique enregistre quatre tables Parquet partitionnées par `event_date`. Le pipeline collectif utilise ces mêmes constructeurs métier dans `gold_core_hudi.py`, avec une écriture Hudi COW et `insert_overwrite`.

## 1. Tables Gold générées

Les quatre tables produites sous `/gold/evenements_web/` sont :

| Table | Granularité | Description |
|---|---|---|
| `daily_metrics` | 1 ligne par date | Volumes d'événements, vues, paniers, achats, utilisateurs et sessions uniques, ainsi que `purchase_value`. |
| `conversion_metrics` | 1 ligne par date | Funnel chronologique View → Cart → Purchase par session et taux de conversion. |
| `product_performance` | Date + produit | Performance des produits : vues, paniers, achats, utilisateurs et valeur associée aux achats. |
| `category_performance` | Date + catégorie | Performance des catégories, nombre de produits, utilisateurs et valeur associée aux achats. |

### Règles de gestion

- Le funnel respecte la chronologie des événements.
- Un panier n'est comptabilisé dans le funnel que s'il survient après une vue.
- Un achat n'est comptabilisé que s'il survient après un panier valide.
- Les sessions sont analysées par date et identifiant de session.
- Les attributs produits sont déterminés de manière déterministe.
- Les catégories avec `category_id` NULL sont exclues de `category_performance`.
- Les taux de conversion sont sécurisés contre la division par zéro.

> **Note sur `purchase_value` :** en l'absence d'un véritable identifiant de commande (`order_id`), cette métrique représente la somme des prix des événements `purchase`. Elle ne constitue pas un chiffre d'affaires certifié de transactions consolidées.

## 2. Tests unitaires Gold

```bash
docker compose run --rm spark python -m unittest discover -s /app/tests -p "test_silver_to_gold.py" -v
```

Résultat attendu :

```text
Ran 9 tests

OK
```

## 3. Exécuter le pipeline Silver → Gold

```bash
docker compose run --rm spark spark-submit --master "local[2]" /app/jobs/silver_to_gold.py --input "hdfs://namenode:9000/silver/evenements_web/date=YYYY-MM-DD" --output-dir "hdfs://namenode:9000/gold/evenements_web"
```

Remplacer la date par la partition Silver réellement disponible.

Le job effectue des vérifications de non-écrasement afin de protéger les résultats existants.

## 4. Vérifier les données Gold

```bash
docker exec namenode hdfs dfs -ls -R /gold/evenements_web
```

Structure :

```text
/gold/evenements_web/
├── daily_metrics/
├── conversion_metrics/
├── product_performance/
└── category_performance/
```

Chaque table contient ses partitions `event_date=YYYY-MM-DD`.

---

# Partie 3 — Spark SQL, Apache Hudi et MLlib

**Responsable : EL BARKAOUI Akram**

**[Code, architecture, commandes et résultats de la partie 3](spark/jobs/partie3_spark_mllib/README.md)**

Le package [`spark/jobs/partie3_spark_mllib/`](spark/jobs/partie3_spark_mllib/) regroupe les analyses de sessions et de cohortes, le modèle de prédiction d'achat, le prototype individuel Parquet/Hudi, le test Upsert et les tests de la partie 3. Le pipeline collectif réutilise les agrégations métier communes de `silver_to_gold.py` et `gold_core_hudi.py`.

| Fichier du package | Rôle |
|---|---|
| `gold_sessions_cohorts.py` | Sessions et cohortes, Gold Analytics Hudi COW |
| `ml_purchase_prediction.py` | Modèle MLlib collectif v3.0-cfg10-brand |
| `snapshot_analytics.py` | Prototype SQL et ML initial, sorties Parquet/Hudi |
| `snapshot_verify.py` | Relecture et contrôles de cohérence du prototype |
| `hudi_upsert_demo.py` | Validation de l'upsert sur une table isolée |
| `tests/` | Tests de la partie 3 |

Les anciens chemins des scripts et des tests restent utilisables par `run_pipeline.bat`, les imports existants et le notebook. Le code métier n'est pas dupliqué.

Le pipeline collectif produit six tables Gold Hudi (quatre Core et deux Analytics) et trois artefacts ML (`model`, `metrics`, `predictions`). Le prototype individuel sous `/partie3/` reste séparé : sept tables Parquet/Hudi et modèle initial à cinq features. Le nettoyage Bronze → Silver relève de la partie 2 ; le nettoyage complémentaire historique du prototype est conservé pour reproduire les anciennes validations.

---

# Résultats de validation

Les résultats de validation doivent être associés au traitement et à la version des données utilisés.

## Validation du pipeline Bronze → Silver → Gold

Les validations précédentes du pipeline principal ont notamment permis de vérifier :

- Ingestion des événements Kafka.
- Écriture dans HDFS Bronze.
- Nettoyage Silver.
- Déduplication Kafka.
- Écriture des données Silver et Rejects.
- Tests unitaires Bronze → Silver.
- Tests unitaires Silver → Gold.
- Réconciliation des quatre tables Gold.

Les résultats doivent être documentés avec la date et le chemin HDFS du run concerné.

## Validation complémentaire de la Partie 3

Les résultats de validation de la Partie 3, notamment les métriques de MLlib, de cohortes, de sessions et de Hudi, doivent être associés à leur propre run.

Les chiffres du pipeline principal et ceux de la Partie 3 ne doivent pas être fusionnés lorsque les traitements ou les règles de déduplication sont différents.

---

# Chemins HDFS

## Pipeline principal

```text
/bronze/evenements_web/
/silver/evenements_web/
/rejects/evenements_web/
/gold/evenements_web/       # Gold Parquet historique
/gold/hudi/core/          # Gold Core collectif
/gold/hudi/analytics/     # Gold Analytics collectif
/gold/ml/                 # ML collectif
```

## Partie 3

```text
/partie3/parquet-v1/
/partie3/hudi-v1/
```

Exemples de sous-répertoires ML :

```text
/partie3/parquet-v1/ml/model
/partie3/parquet-v1/ml/metrics
/partie3/parquet-v1/ml/predictions
```

Les données HDFS et les modèles générés ne sont pas versionnés dans Git.

---

# Tests

Les tests unitaires couvrent les différentes étapes du traitement.

| Module | Tests |
|---|---|
| Bronze → Silver | Tests de nettoyage, validation et transformation. |
| Silver → Gold | Tests des agrégations, du funnel et des règles métier. |
| Partie 3 | Tests des sessions, cohortes, préparation ML, anti-leakage et prototype ([package](spark/jobs/partie3_spark_mllib/tests/)). |

Pour exécuter l'ensemble des tests disponibles :

```powershell
docker compose run --rm spark python -m unittest discover -s /app/tests -v
```

Les résultats réels doivent être conservés dans les rapports de validation.

---

# Intégration collective et perspectives

Les chemins de stockage, les règles d'intégration et l'orchestration quotidienne doivent être coordonnés avec les membres responsables des modules HDFS, Hudi, Airflow et Superset.

Perspectives :

- Intégration des traitements au workflow Airflow.
- Mise à jour incrémentale des tables analytiques.
- Intégration des tables Parquet et Hudi à Superset.
- Amélioration de la gestion des partitions et des reprises.
- Validation sur plusieurs journées de données.
- Amélioration du modèle ML et de sa validation temporelle.

L'architecture actuelle constitue une base de traitement distribuée et analytique permettant d'explorer les événements e-commerce, de construire des indicateurs métier et d'expérimenter des analyses avancées.

---