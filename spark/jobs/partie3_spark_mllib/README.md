# Partie 3 — Spark SQL, Apache Hudi et MLlib

**Responsable : EL BARKAOUI Akram — Projet Big Data IL-02**

Cette partie concerne les analyses Spark SQL,
le stockage des résultats Gold avec Apache Hudi
et la prédiction d'achat avec MLlib.

## Documentation et code source

- [Dossier de la partie 3](spark/jobs/partie3_spark_mllib/)
- [Documentation complète](spark/jobs/partie3_spark_mllib/README.md)
- [Tests automatisés](spark/jobs/partie3_spark_mllib/tests/)
- [Résultats de validation](spark/jobs/partie3_spark_mllib/validation_2026-11-27.md)


Ce module transforme les événements Silver (Parquet) en indicateurs analytiques et en exemples de prédiction d'achat. Il s'intègre au pipeline collectif sans reprendre la responsabilité de l'ingestion Kafka ni du nettoyage Bronze → Silver.

## Organisation du code

```text
spark/jobs/
├── bronze_to_silver.py       
├── silver_to_gold.py           
├── gold_core_hudi.py          
└── partie3_spark_mllib/        
    ├── __init__.py
    ├── README.md
    ├── gold_sessions_cohorts.py
    ├── ml_purchase_prediction.py
    ├── snapshot_analytics.py
    ├── snapshot_verify.py
    ├── hudi_upsert_demo.py
    ├── validation_2026-11-27.md
    └── tests/
        ├── __init__.py
        ├── test_gold_sessions_cohorts.py
        ├── test_ml_purchase_prediction.py
        └── test_snapshot_analytics.py
```

| Fichier | Contenu |
|---|---|
| [`gold_sessions_cohorts.py`](gold_sessions_cohorts.py) | Calcul des sessions et cohortes, écriture Gold Analytics en Hudi Copy-on-Write. |
| [`ml_purchase_prediction.py`](ml_purchase_prediction.py) | Modèle collectif v3.0-cfg10-brand : features, split utilisateur, entraînement, évaluation et sauvegarde. |
| [`snapshot_analytics.py`](snapshot_analytics.py) | Prototype individuel : analyses SQL, funnel, cohortes, résultats Parquet/Hudi et modèle initial à cinq features. |
| [`snapshot_verify.py`](snapshot_verify.py) | Relecture du snapshot individuel, contrôles de cohérence et chargement du modèle initial. |
| [`hudi_upsert_demo.py`](hudi_upsert_demo.py) | Test isolé d'insertion et de mise à jour, absence de doublons et historique des commits. |
| [`tests/`](tests/) | Tests des sessions, cohortes, features ML, prévention des fuites d'information et prototype. |
| [`validation_2026-11-27.md`](validation_2026-11-27.md) | Résultats historiques du prototype, conservés pour la traçabilité. |

Les anciens fichiers `spark/jobs/gold_analytics_hudi.py`, `ml_purchase_prediction.py`, `partie3_analytics.py`, `partie3_verify.py` et `partie3_hudi_upsert_demo.py` restent des points d'entrée de compatibilité. Ils redirigent vers le package sans dupliquer les traitements. Les anciens points d'entrée des tests restent également disponibles dans `spark/tests/`. Les commandes du pipeline collectif et les imports du notebook restent inchangés.

## Flux des données

```mermaid
flowchart TD
    S[Silver Parquet dans HDFS] --> C[Gold Core - agrégations communes]
    S --> A[Gold Analytics - sessions et cohortes]
    S --> M[MLlib - prédiction d'achat]
    C --> G[Gold Hudi COW dans HDFS]
    A --> G
    M --> R[Modèle, métriques et prédictions dans HDFS]
    G --> V[Consommation analytique / dashboard]
    R --> V
```

Le pipeline collectif produit six tables Gold. Les quatre premières proviennent des agrégations communes (`silver_to_gold.py`, `gold_core_hudi.py`) ; la partie 3 complète ces tables avec les sessions et les cohortes.

| Table | Grain | Rôle |
|---|---|---|
| `daily_metrics` | Date d'événement | Volumes quotidiens, utilisateurs, sessions, valeur des achats. |
| `conversion_metrics` | Date d'événement | Funnel chronologique vue → panier → achat. |
| `product_performance` | Date + produit | Consultations, paniers, achats et valeur par produit. |
| `category_performance` | Date + catégorie | Indicateurs par catégorie. |
| `sessions` | Utilisateur + session | Début, fin, durée observée, événements, produits distincts, rebond. |
| `cohort_metrics` | Cohorte + date d'activité | Utilisateurs actifs et rétention sur les dates observées. |

Le funnel ne compte que les étapes successives dans l'ordre temporel attendu, au sein d'une session-jour ; il ne garantit pas qu'il s'agisse du même produit. La cohorte correspond à la première activité observée et non à une inscription. La valeur d'achat est la somme des prix des événements `purchase`, pas un chiffre d'affaires certifié.

## Stockage Hudi

Les tables Gold du pipeline collectif utilisent Hudi 0.15.0, en mode Copy-on-Write (fichiers Parquet et métadonnées `.hoodie`). L'opération `insert_overwrite` remplace les partitions recalculées ; elle suppose une entrée complète pour les partitions visées. `updated_at` est le champ de précombinaison. Les tables Core sont partitionnées par `event_date`, les sessions par `session_date` et les cohortes par `cohort_date`. Le calcul des cohortes doit prendre en compte l'historique disponible, pas seulement un fragment arbitraire de données.

Le prototype historique sous `/partie3/` est indépendant : il matérialise sept tables (deux Silver et cinq Gold), en Parquet ou Hudi non partitionné avec `upsert`. Le test `hudi_upsert_demo.py` vérifie l'upsert sur une table créée spécialement pour le test, sans modifier Gold.

## Machine Learning

Le modèle prédit si un achat survient après le premier événement d'une session. Les sessions commençant par un achat sont exclues. Le label est 1 en cas d'achat ultérieur observé, 0 sinon. Les features utilisent le contexte connu au premier événement et uniquement les sessions antérieures terminées avant celui-ci. Le split déterministe `pmod(xxhash64(user_id), 10)` garde toutes les sessions d'un utilisateur dans le même ensemble (environ 80 % Train, 20 % Test).

Le modèle initial du prototype utilise cinq features (prix, heure, premier événement panier, présence de catégorie et de marque), une pondération des classes et un seuil de 0,5. Le modèle collectif v3 utilise 13 features numériques (contexte, heure cyclique, historique, récence et taux passés) et trois catégorielles (deux niveaux de catégorie et marque regroupée). Les 50 marques les plus fréquentes sont choisies sur Train uniquement. Le Pipeline MLlib enchaîne VectorAssembler, StandardScaler, StringIndexer, OneHotEncoder, VectorAssembler et LogisticRegression. Les transformations apprises sont ajustées sur Train puis réutilisées sur Test.

| Paramètre | Prototype | Modèle collectif v3 |
|---|---:|---:|
| `maxIter` | 50 | 50 |
| `regParam` | 0,01 | 0,001 |
| Seuil | 0,50 | 0,075 |
| Pondération des classes | Oui | Non |

Le seuil v3 facilite la détection d'achats rares, mais son optimalité n'a pas été établie. Les scores ne sont pas considérés comme calibrés sans validation spécifique. Les sorties ML sont `model`, `metrics` et `predictions`. Le PipelineModel sauvegardé permet de refaire des prédictions sur des features préparées avec les mêmes règles ; le regroupement des marques est une étape amont qui doit rester cohérente avec celui appris sur Train.

## Exécution — PowerShell, depuis la racine du dépôt

Prérequis : Docker Desktop, services HDFS opérationnels, partition Silver disponible. Spark/PySpark 3.5.1, Java 17, Python 3.11 et Hudi 0.15.0. Ne pas rejouer le producteur ni supprimer les volumes pour une simple analyse.

Si le dépôt est ouvert dans un worktree de nom différent, réutiliser le nom du projet Compose initial pour retrouver les mêmes volumes HDFS (vérifier avec `docker compose ls`). Dans notre environnement de démonstration, ce nom est `ecommerce-clickstream-analytics`. Ne pas créer un second cluster pour cette seule réorganisation.

```powershell
$env:COMPOSE_PROJECT_NAME = 'ecommerce-clickstream-analytics'
docker compose up -d
docker compose build spark
docker exec namenode hdfs dfsadmin -safemode get
docker exec namenode hdfs dfs -ls /silver/evenements_web
```

Utiliser la date d'ingestion réellement présente (elle peut différer de la date des événements). Le répertoire de destination suivant est unique, afin de ne pas écraser les résultats collectifs.

```powershell
$silver = 'hdfs://namenode:9000/silver/evenements_web/date=2026-11-27'
$root = 'hdfs://namenode:9000/soutenance/' + (Get-Date -Format 'yyyyMMdd-HHmmss')
$jobs = '/app/jobs/partie3_spark_mllib'
$hudi = @(
  '--master','local[2]',
  '--packages','org.apache.hudi:hudi-spark3.5-bundle_2.12:0.15.0',
  '--conf','spark.serializer=org.apache.spark.serializer.KryoSerializer',
  '--conf','spark.sql.catalog.spark_catalog=org.apache.spark.sql.hudi.catalog.HoodieCatalog',
  '--conf','spark.sql.extensions=org.apache.spark.sql.hudi.HoodieSparkSessionExtension',
  '--conf','spark.kryo.registrator=org.apache.spark.HoodieSparkKryoRegistrar'
)
```

**Gold Core (partagé), Gold Analytics et ML collectif :**

```powershell
docker compose run --rm --no-deps spark spark-submit @hudi /app/jobs/gold_core_hudi.py --input $silver --output-dir "$root/gold/core"
docker compose run --rm --no-deps spark spark-submit @hudi "$jobs/gold_sessions_cohorts.py" --input $silver --output-dir "$root/gold/analytics"
docker compose run --rm --no-deps spark spark-submit --master 'local[2]' "$jobs/ml_purchase_prediction.py" --input $silver --output-root "$root/ml" --model-version 'v3.0-cfg10-brand' --threshold 0.075 --top-n-brands 50
```

Chaque commande doit réussir avant de passer à la suivante. Le premier téléchargement Maven de Hudi nécessite un accès réseau. Le job ML utilise le mode `overwrite` sur ses trois artefacts : conserver une racine distincte pour comparer plusieurs modèles.

**Test Upsert :**

```powershell
docker compose run --rm --no-deps spark spark-submit @hudi "$jobs/hudi_upsert_demo.py"
```

**Prototype individuel (facultatif, distinct de la version collective) :**

```powershell
$snapshot = "$root/prototype-parquet"
docker compose run --rm --no-deps spark spark-submit --master 'local[2]' "$jobs/snapshot_analytics.py" --input $silver --output-root $snapshot
docker compose run --rm --no-deps spark spark-submit --master 'local[2]' "$jobs/snapshot_verify.py" --output-root $snapshot
$snapshotHudi = "$root/prototype-hudi"
docker compose run --rm --no-deps spark spark-submit @hudi "$jobs/snapshot_analytics.py" --input $silver --output-root $snapshotHudi --format hudi --skip-ml
docker compose run --rm --no-deps spark spark-submit @hudi "$jobs/snapshot_verify.py" --output-root $snapshotHudi --format hudi --skip-ml
```

**Tests et vérification :**

```powershell
# Tests de la partie 3 uniquement
docker compose run --rm --no-deps spark python -m unittest discover -s /app/jobs/partie3_spark_mllib/tests -v
# Tous les tests du projet (points d'entrée compatibles)
docker compose run --rm --no-deps spark python -m unittest discover -s /app/tests -v
docker exec namenode hdfs dfs -ls -R /soutenance
```

HDFS : http://localhost:9870 (Browse Directory : http://localhost:9870/explorer.html). Spark UI est disponible pendant l'exécution si le port est publié ; le notebook de démonstration utilise le port 4041 côté hôte.

## Résultats de référence et limites

Validation historique du 27/11/2026 : 199 862 événements après retrait de 138 doublons métier, 47 699 sessions et 38 440 utilisateurs. L'échantillon couvre le 01/10/2019 : J0 = 100 %, J+1 non mesurable. Le funnel individuel compte 47 676 sessions avec vue, 1 786 avec panier après vue et 1 000 avec achat après panier (2,10 % de conversion globale). Le calcul Gold Core collectif groupe par date et identifiant de session, et peut donner un comptage des vues différent (47 674 dans la validation du 09/12/2026).

Comparaison sur les mêmes 9 410 sessions de test (619 achats réels), après 38 248 sessions d'entraînement :

| Métrique | Initial | Collectif v3 |
|---|---:|---:|
| Accuracy | 45,73 % | 68,54 % |
| Precision achat | 7,79 % | 10,81 % |
| Recall achat | 66,88 % | 52,18 % |
| F1 achat | 13,95 % | 17,91 % |
| AUC-ROC | 0,5745 | 0,6612 |
| AUC-PR | 0,0778 | 0,1396 |
| Faux positifs | 4 902 | 2 664 |

Ces valeurs proviennent des validations locales des versions précédentes ; elles ne sont pas le résultat d'une nouvelle exécution après réorganisation. Les 35 tests collectifs avaient réussi le 09/12/2026. L'exactitude seule est trompeuse : prédire toujours non-achat donne 93,42 % d'accuracy mais ne détecte aucun acheteur. Le modèle v3 améliore notamment F1 et les AUC, mais le rappel diminue. Les deux versions diffèrent par les features, la pondération, la régularisation et le seuil : on ne peut pas isoler l'effet des seules features.

Limites : une seule journée d'événements, un DataNode, Spark local[2] lors de la démonstration (deux threads et non deux machines), modèle évalué sur des sessions historiques et non sur un flux de nouveaux visiteurs. L'orchestration Airflow/Superset relève de l'intégration collective. Les données et modèles HDFS ne sont pas versionnés dans Git.
