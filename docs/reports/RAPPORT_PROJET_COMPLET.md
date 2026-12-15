# Rapport complet - E-commerce Clickstream Analytics

## 1. Resume executif

Le projet E-commerce Clickstream Analytics est une plateforme Big Data locale qui
collecte, conserve, transforme, analyse et visualise les clics des visiteurs d'un
site e-commerce.

Le but n'est pas seulement d'enregistrer les evenements. Le projet construit une
chaine complete, depuis la generation de donnees jusqu'a des tableaux de bord
metiers :

1. Un producteur Python lit un fichier CSV historique et envoie les evenements dans Kafka.
2. Kafka sert de tampon distribue et conserve temporairement les messages.
3. Un job Spark Structured Streaming lit Kafka et ecrit les donnees brutes dans HDFS.
4. Spark nettoie les donnees, dedoublonne les evenements et cree les zones Silver.
5. Spark construit les indicateurs Gold, les sessions, les cohortes et les analyses ML.
6. Apache Hudi conserve les jeux de donnees transformes avec gestion des versions.
7. Airflow orchestre les traitements Silver, Gold, ML et l'export PostgreSQL.
8. PostgreSQL fournit les donnees analytiques structurees.
9. Apache Superset affiche les resultats sous forme de graphiques et dashboards.

L'equivalent metier final est une plateforme permettant de comprendre :

- combien d'evenements sont recus ;
- quels produits sont consultes, ajoutes au panier ou achetes ;
- quelles categories performent le mieux ;
- quels utilisateurs et sessions se transforment en clients ;
- quelle est la progression dans le tunnel de conversion ;
- quel est le comportement de retention des utilisateurs ;
- quelle session risque de conduire a un achat.

---

## 2. Probleme metier represente

Les actions d'un visiteur sont appelees **evenements de parcours**. Dans ce projet,
un evenement contient notamment :

| Champ | Signification |
|---|---|
| `event_time` | date et heure de l'action |
| `event_type` | type d'action : `view`, `cart` ou `purchase` |
| `product_id` | identifiant du produit concerne |
| `category_id` | identifiant numerique de la categorie |
| `category_code` | chemin metier de la categorie |
| `brand` | marque du produit |
| `price` | prix du produit |
| `user_id` | identifiant stable de l'utilisateur |
| `user_session` | identifiant de la session de navigation |

Les trois types d'evenements representent les principales actions du parcours :

- `view` : l'utilisateur consulte un produit ;
- `cart` : l'utilisateur ajoute le produit au panier ;
- `purchase` : l'utilisateur achete le produit.

Ces donnees permettent de construire des indicateurs tels que le nombre de vues,
le chiffre d'affaires observe, le nombre de sessions converties ou le taux de
passage d'une etape du tunnel a la suivante.

---

## 3. Architecture globale

```text
                                      ┌───────────────────────┐
                                      │  Docker Compose       │
                                      │  environnement unique │
                                      └───────────┬───────────┘
                                                  │
echantillon CSV                                   ▼
      │                                  ┌────────────────┐
      └──────────────────────────────────►│ Producteur     │
                                         │ Python         │
                                         └───────┬────────┘
                                                 │ JSON
                                                 ▼
                                         ┌────────────────┐
                                         │ Apache Kafka   │
                                         │ topic :        │
                                         │ evenements_web │
                                         └───────┬────────┘
                                                 │ Streaming
                                                 ▼
                                         ┌────────────────┐
                                         │ Apache Spark   │
                                         │ Structured     │
                                         │ Streaming      │
                                         └───────┬────────┘
                                                 │ JSONL
                                                 ▼
                                         ┌────────────────┐
                                         │ HDFS - Bronze  │
                                         │ donnees brutes │
                                         └───────┬────────┘
                                                 │
                                                 ▼
                                         ┌────────────────┐
                                         │ Spark - Silver │
                                         │ nettoyage      │
                                         │ validation     │
                                         │ dedoublonnage  │
                                         └───────┬────────┘
                                                 │
                       ┌─────────────────────────┼─────────────────────────┐
                       ▼                         ▼                         ▼
                ┌────────────┐           ┌─────────────┐          ┌────────────┐
                │ Gold Core │           │ Gold Analytics│         │ MLlib     │
                │ metriques  │           │ sessions      │         │ prediction│
                │ produits   │           │ cohortes      │         │ achat     │
                └─────┬──────┘           └──────┬────────┘         └─────┬──────┘
                      │                         │                        │
                      └───────────────┬─────────┴────────────────────────┘
                                      │ Apache Hudi COW
                                      ▼
                               ┌─────────────┐
                               │ PostgreSQL  │
                               │ analytique  │
                               └──────┬──────┘
                                      ▼
                               ┌─────────────┐
                               │ Apache      │
                               │ Superset    │
                               └─────────────┘
```

Airflow se trouve au centre de l'execution quotidienne. Il declenche les verifications,
les traitements Spark, les controles de sortie et l'export vers PostgreSQL.

---

## 4. Technologies utilisees

| Technologie | Role dans le projet | Emplacement |
|---|---|---|
| Docker Desktop | Execute tous les services dans des conteneurs | Machine locale |
| Docker Compose | Definit les relations entre services | `docker-compose.yml` |
| Python | Producteur, scripts utilitaires et transformations | Racine et Airflow |
| Apache Kafka 3.8 | Transport des evenements | Service `kafka` |
| Hadoop HDFS 3.5 | Stockage des zones Bronze, Silver, Gold et ML | Services `namenode` et `datanode` |
| Apache Spark 3.5.1 | Nettoyage, agrégation, Hudi et Machine Learning | Service/image `clickstream-spark` |
| PySpark | API Python pour Spark | Jobs sous `parts/partie2-ingestion/jobs/` et `parts/partie3-analytics/jobs/` |
| Apache Hudi 0.15 | Tables de donnees versionnees, type Copy-On-Write | Silver et Gold |
| Apache Airflow 2.10.5 | Planification et validation des traitements | `parts/partie4-orchestration/airflow/` |
| PostgreSQL 17 | Stockage analytique pour Superset | Base analytique et metadonnees |
| Apache Superset 6 | Visualisation des metriques | Service `superset` |

---

## 5. Organisation du depot

### Fichiers d'orchestration

- `docker-compose.yml` : compose tous les services du projet.
- `start_analytics.ps1` : genere les secrets locaux, construit les images et demarre
  l'infrastructure complete.
- `run_pipeline.bat` : automatisation Windows pour ingestion, Bronze et traitement DAG.
- `.env.example` : modele des variables d'environnement.
- `.env` : secrets locaux generes automatiquement. Ce fichier ne doit pas etre partage
  ou ajoute au depot Git.

### Ingestion

- `parts/partie1-kafka/producer/producer_flux.py` : producteur Kafka principal.
- `parts/partie1-kafka/data/sample_200k.csv` : donnees source de 200000 evenements.
- `parts/partie2-ingestion/jobs/kafka_to_bronze_streaming.py` : streaming Kafka vers HDFS Bronze.
- `parts/partie2-ingestion/tests/fixtures/consumer-test-events.jsonl` : exemple d'evenements pour les tests.

### Spark

- `parts/partie2-ingestion/jobs/bronze_to_silver.py` : traitement general Bronze vers Silver.
- `parts/partie3-analytics/jobs/silver_to_gold.py` : fonctions metiers communes des agregations Gold.
- `parts/partie3-analytics/jobs/gold_core_hudi.py` : metriques quotidiennes, produits, categories et tunnel.
- `parts/partie3-analytics/jobs/gold_analytics_hudi.py` : sessions et cohortes.
- `parts/partie3-analytics/jobs/ml_purchase_prediction.py` : modele de prediction d'achat.
- `parts/partie4-orchestration/jobs/export_gold_to_postgres.py` : export des quatre tables Gold principales.

### Airflow

- `parts/partie4-orchestration/airflow/dags/clickstream_pipeline.py` : DAG principal des traitements.
- `parts/partie4-orchestration/airflow/dags/clickstream_ingestion.py` : DAG d'ingestion par lots.
- `parts/partie4-orchestration/airflow/scripts/pipeline_utils.py` : fonctions d'execution, controles et validations.

### Superset

- `parts/partie4-orchestration/superset/init-db.sh` : cree les utilisateurs et bases PostgreSQL.
- `parts/partie4-orchestration/superset/superset_config.py` : configuration du serveur Superset.
- `parts/partie4-orchestration/superset/exports/clickstream_dashboard.zip` : dashboard exporte a importer.

### Partie 3

- `parts/partie3-analytics/jobs/advanced_analytics/snapshot_analytics.py` : analyses avancees et rapports Parquet/Hudi.
- `parts/partie3-analytics/jobs/advanced_analytics/snapshot_verify.py` : verification des sorties avancees.
- `parts/partie3-analytics/jobs/experiments/` : variantes des experiences ML.
- `parts/partie3-analytics/jobs/advanced_analytics/` : analyses sessions/cohortes et demonstrations Hudi.

---

## 6. La file Kafka

### Topic

Le topic principal est `evenements_web`.

Il contient trois partitions, ce qui permet un traitement parallele. La cle de chaque
message est `user_session`. Ainsi, les evenements d'une meme session sont places
sur la meme partition, ce qui preserve leur regroupement.

Depuis l'hote Windows, Kafka est expose sur `localhost:9092`. Depuis les conteneurs,
Kafka est joint avec `kafka:19092`.

### Production

Le producteur `producer_flux.py` lit un fichier CSV par paquets de 10000 lignes.
Chaque ligne devient un objet JSON.

Il propose deux modes :

- **fixe** : produit les evenements a un debit constant ;
- **rejeu** : respecte la difference d'horaires entre les evenements historiques,
  acceleree par un facteur de vitesse.

Dans Docker Compose, le producteur est configure pour rejouer 200000 evenements
avec un debit accelere.

Un message n'est considere confirme que lorsque Kafka retourne l'accuse de reception.
Le nombre attendu en cas d'execution normale est :

```text
Envoyes : 200000 | Confirmes : 200000 | Erreurs : 0
```

Il est recommande de ne pas rejouer automatiquement l'echantillon complet tant que
les 200000 evenements sont deja presents dans le topic.

---

## 7. HDFS Bronze

Le job `kafka_to_bronze_streaming.py` utilise Spark Structured Streaming.

Son fonctionnement est :

1. Lire les donnees du topic Kafka a partir d'un checkpoint.
2. Convertir chaque valeur JSON en structure Spark.
3. Ajouter les metadonnees Kafka : topic, partition et offset.
4. Construire une enveloppe :

```json
{
  "event": {
    "event_time": "...",
    "event_type": "view"
  },
  "_kafka": {
    "topic": "evenements_web",
    "partition": 0,
    "offset": 123
  }
}
```

5. Ecrire chaque micro-lot sous forme de fichiers JSONL dans une partition datee.

Le chemin general est :

```text
/bronze/evenements_web/date=YYYY-MM-DD/
```

La date utilisee est la date UTC d'ingestion dans HDFS. Elle ne correspond pas
necessairement a la date originale d'une interaction dans le fichier source.

Spark utilise un checkpoint HDFS pour retenir la position du streaming :

```text
/checkpoints/bronze/evenements_web
```

La semantique est l'ecriture puis l'engagement des offsets : Kafka ne confirme
progressivement son statut que lorsque Spark a reussi a enregistrer le micro-lot
dans HDFS.

---

## 8. Zone Silver

La zone Silver regroupe les evenements lus depuis Bronze, transforms et valides.

Le traitement `bronze_to_silver.py` realise les operations suivantes.

### Lecture schemae

Le JSON est lu avec un schéma explicite. Les champs inattendus ou mal formes sont
detectes. Le champ `_corrupt_record` garde la trace d'un JSON invalide.

### Normalisation du temps

Deux formats sont acceptes :

- `2019-10-01 05:30:07 UTC` ;
- `2026-11-22T12:20:00Z`.

Le champ normalise `event_time` est au format horodatage Spark.

### Validation

Les rejets possibles sont accumules dans `rejection_reason` :

- JSON invalide ;
- type d'evenement invalide ;
- identifiant produit invalide ;
- identifiant utilisateur invalide ;
- date invalide ;
- prix absent ou negatif ;
- session absente ;
- metadonnees Kafka absentes.

Un evenement peut etre rejeté pour plusieurs raisons.

### Dedoublonnage technique

Les metadonnees Kafka permettent d'identifier exactement un evenement :

```text
topic + partition + offset
```

Le premier enregistrement pour une meme combinaison est conserve.

### Dedoublonnage metier

Le projet detecte egalement les repetitions ayant les neuf champs metiers identiques.
Le premier evenement est conserve en Silver. Les doublons sont places dans Rejects
avec le motif `duplicate_business_event`.

Cette etape peut supprimer plusieurs lignes identiques meme si elles correspondent
occasionnellement a des actions tres proches. Elle est necessaire parce que le
jeu source ne fournit pas d'identifiant d'evenement unique.

### Apache Hudi Silver

Silver est conserve comme table Apache Hudi Copy-On-Write.

- Clé d'enregistrement : topic, partition Kafka et offset ;
- champ de partition : `event_date` ;
- champ de precombinaison : `updated_at`.

Cette methode permet d'identifier les evenements et de les reconstruire sans
dupliquer une meme clé lors d'une reexecution.

La sortie est généralement située sous :

```text
/silver/airflow/date=YYYY-MM-DD
/rejects/airflow/date=YYYY-MM-DD
```

---

## 9. Zone Gold

Les tables Gold sont des vues analytiques preparees pour les dashboards.

### Daily metrics

Une ligne par jour contient :

- nombre total d'evenements ;
- nombre de vues ;
- nombre d'ajouts au panier ;
- nombre d'achats ;
- nombre d'utilisateurs distincts ;
- nombre de sessions distinctes ;
- valeur observee des achats.

Le champ `purchase_value` correspond a la somme des prix des evenements
`purchase`. Il ne remplace pas un chiffre d'affaires comptable certifie.

### Product performance

Une ligne par couple jour/produit contient :

- vues ;
- paniers ;
- achats ;
- utilisateurs uniques ;
- valeur d'achat ;
- marque et categorie representees.

### Category performance

Une ligne par couple jour/categorie contient :

- vues ;
- paniers ;
- achats ;
- produits distincts ;
- utilisateurs distincts ;
- valeur d'achat.

Les categories ayant un identifiant nul sont exclues.

### Conversion metrics

Cette table calcule un tunnel sequentiel :

```text
vue -> panier apres la vue -> achat apres le panier
```

Les horodatages doivent être strictement croissants. Une meme seconde ou un
evenement hors de l'ordre chronologique ne fait pas avancer le tunnel.

Les taux calculés sont :

- consultation vers panier ;
- panier vers achat ;
- consultation vers achat.

### Sessions

Une ligne par utilisateur/session contient notamment :

- heure de début ;
- heure de fin ;
- durée ;
- nombre d'evenements ;
- nombre de produits distincts ;
- vues, paniers et achats ;
- valeur d'achat ;
- conversion ;
- rebond, c'est-a-dire une session contenant un seul evenement.

### Cohortes

Une cohorte est definie comme l'ensemble des utilisateurs vus pour la première fois
pendant une période observee.

Pour chaque jour :

- `cohort_size` donne la taille initiale de la cohorte ;
- `active_users` donne les utilisateurs revenus ;
- `retention_rate` donne le pourcentage de retour.

La premiere date observee est considere comme J0. Sans historique couvrant plusieurs
jours, il est impossible d'observer J+1 ou J+7.

Les tables Gold utilisent egalement Hudi COW. Elles sont partiellement repartitionnees
par date ou par clé de session selon leur grain.

---

## 10. Machine Learning

Le modele est un modele de regression logistique construit avec Spark MLlib.

### Objectif

Predire si une session achetera apres son premier evenement eligible.

Le point de decision, appele T0, correspond au premier evenement `view` ou `cart`
d'une session.

Le modele cherche donc a répondre :

> A partir des premières informations connues, cette session va-t-elle acheter plus tard ?

### Label

Le label est egal a 1 si la session contient un achat après T0.

Une session commençant directement par un achat est exclue.

### Variables numeriques

Le modele utilise notamment :

- prix transformé avec `log1p` ;
- indicateur d'ajout au panier ;
- connaissance d'une categorie ;
- connaissance d'une marque ;
- heure cyclique ;
- nombre historique d'achats ;
- nombre historique de paniers ;
- nombre historique d'evenements ;
- ancienneté approximative depuis la dernière session ;
- taux d'achat historique ;
- taux de panier historique.

### Variables categorielles

- niveau principal de `category_code` ;
- sous-niveau de `category_code` ;
- marque, regroupée dans les 50 marques les plus fréquentes du jeu d'entraînement.

Les categories, marques ou valeurs absentes sont representees comme `unknown`.

### Separation des donnees

Les sessions sont divisees par utilisateur afin qu'une meme personne n'apparaisse pas
a la fois dans l'entraînement et dans le test.

Cette separation evite une fuite directe entre train et test.

### Importance du temps

L'historique utilisateur est construit seulement avec des sessions terminees avant T0.

Le modele n'utilise donc pas :

- l'achat du milieu de la session courante ;
- les événements terminaux de la session courante ;
- les sessions futures ;
- les sessions chevauchees non encore terminees.

### Sorties

Le traitement enregistre :

- `/ml/airflow/date=YYYY-MM-DD/model` : modèle Spark ;
- `/ml/airflow/date=YYYY-MM-DD/metrics` : metriques d'evaluation ;
- `/ml/airflow/date=YYYY-MM-DD/predictions` : predictions de test.

Le modele est une aide predictive, pas une certitude. Avec un petit échantillon ou
une seule journée observable, ses resultats ne peuvent pas être generaliés.

---

## 11. Apache Airflow

### DAG principal

Le DAG `clickstream_pipeline` contient les tâches suivantes :

1. `check_environment`
2. `check_infrastructure`
3. `check_bronze_availability`
4. `validate_bronze`
5. `verify_bronze_fingerprint`
6. `spark_silver`
7. `spark_rejects`
8. `validate_silver_rejects`
9. `gold_core`
10. `gold_analytics`
11. `ml_training`
12. `verify_final_bronze_fingerprint`
13. `validate_outputs`
14. `export_gold_to_postgres`

Chaque tâche attend que la précédente réussisse. Un traitement ne doit pas produire
une suite erronée silencieusement.

### Date de traitement

Le paramètre principal est `process_date`, au format `YYYY-MM-DD`.

Il doit correspondre a une partition HDFS Bronze existante. Sinon, Airflow saute
le lot avec l'état `skipped`.

Si aucun paramètre n'est fourni pour une execution planifiee, Airflow utilise
generalement le jour précédent l'intervalle planifié.

### Empreinte de Bronze

Avant de traiter les données, Airflow calcule une empreinte de contrôle des fichiers
Bronze. Elle est enregistrée sous :

```text
/airflow_metadata/date=YYYY-MM-DD/bronze.sha256
```

Si les fichiers changent après le premier enregistrement, le traitement est bloqué.
Cette mesure evite de recalculer Silver ou Gold sur des données modifiées à mi-cycle.

### Relance d'une tâche

L'orchestration vérifie certaines sorties avant de relancer un traitement.

- Si Silver est complet, elle peut sauter sa recréation.
- Si Gold est complet, elle peut sauter sa recréation.
- Si le ML est complet, elle peut sauter son recalcul.
- Une sortie incomplète peut provoquer un blocage explicite plutôt qu'une
  écriture potentiellement corrompue.

Cette logique rend les relances plus sûres.

---

## 12. PostgreSQL analytique

Le service `analytics-postgres` expose PostgreSQL localement sur le port `5434`.

Il contient :

- une base `analytics` pour les données analytiques ;
- une base `superset_meta` pour les métadonnées de Superset ;
- les utilisateurs `analytics_user` et `superset_user`.

Le job `export_gold_to_postgres.py` exporte les tables suivantes :

- `daily_metrics` ;
- `product_performance` ;
- `category_performance` ;
- `conversion_metrics`.

Chaque export utilise une table temporaire puis une transaction PostgreSQL.

Le nombre de lignes est vérifié entre Hudi et PostgreSQL. Si les totaux differents,
l'export est interrompu.

Les données exportées pour une même date sont remplacées avant reinsertion. Cela
evite les doublons lors d'une nouvelle execution.

---

## 13. Apache Superset

Superset fournit la couche de restitution finale.

Les sorties attendues sont :

- redirection vers une interface web ;
- tableaux de bord ;
- graphiques quotidiens ;
- classement des produits ;
- analyse des categories ;
- tunnel de conversion ;
- indicateurs sessions et cohortes si les sources sont connectées.

L'interface est disponible sur :

```text
http://localhost:8088
```

Airflow est disponible sur :

```text
http://localhost:8081
```

Kafka UI est disponible sur :

```text
http://localhost:8080
```

L'interface HDFS est disponible sur :

```text
http://localhost:9870
```

---

## 14. Demarrage sur un poste Windows

### Prerequis

- Docker Desktop démarré ;
- Git ;
- Python 3 ;
- PowerShell ;
- ressources suffisantes pour Kafka, HDFS, Spark, Airflow et Superset.

### Demarrage complet

Depuis la racine du projet :

```powershell
powershell -ExecutionPolicy Bypass -File .\start_analytics.ps1
```

Le script :

1. crée les secrets dans `.env` si nécessaire ;
2. démarre Kafka et HDFS ;
3. construit les images nécessaires ;
4. initialise Airflow ;
5. démarre PostgreSQL analytique ;
6. initialise Superset ;
7. démarre Superset.

Les mots de passe generes sont conserves dans `.env`.

### Demarrage leger

Pour démarrer seulement l'infrastructure de collecte :

```powershell
docker compose up -d
```

Cette commande démarre Kafka, HDFS, Kafka UI et les services associés.

### Pipeline automatique Windows

```bat
.\run_pipeline.bat
```

Ce script :

- vérifie Docker ;
- démarre Kafka et HDFS ;
- construit Spark ;
- produit les 200000 événements ;
- démarre le consommateur Kafka vers Bronze ;
- attend le lag Kafka égal à zéro ;
- déclenche le DAG Airflow.

Il faut l'utiliser avec prudence car l'envoi du fichier de 200000 événements peut
dupliquer des données dans un topic déjà alimenté.

---

## 15. Demarrage manuel detaille

### Etape 1 - Démarrer l'infrastructure

```powershell
docker compose up -d
docker compose ps -a
```

### Etape 2 - Envoyer les événements

```powershell
docker compose run --rm producteur
```

### Etape 3 - Demarrer le consommateur Bronze

```powershell
docker compose --profile consumer up -d consumer-hdfs
docker compose logs -f consumer-hdfs
```

### Etape 4 - Surveiller le groupe consommateur

```powershell
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh `
  --bootstrap-server localhost:9092 `
  --group hdfs-bronze-consumer `
  --describe
```

Le lag doit devenir zéro.

### Etape 5 - Verifier Bronze

```powershell
docker exec namenode hdfs dfs -ls -R /bronze/evenements_web
```

### Etape 6 - Construire Spark

```powershell
docker compose build spark
```

### Etape 7 - Executer les tests

```powershell
docker compose run --rm spark python -m unittest discover -s /workspace/parts/partie2-ingestion/tests -v
docker compose run --rm spark python -m unittest discover -s /workspace/parts/partie3-analytics/tests -v
docker compose run --rm spark python -m unittest discover -s /workspace/parts/partie3-analytics/jobs/advanced_analytics/tests -v
```

### Etape 8 - Declencher le DAG

Dans l'interface Airflow :

1. ouvrir `clickstream_pipeline` ;
2. retirer sa pause ;
3. declencher le DAG ;
4. fournir `process_date` égal a une partition Bronze existante.

Depuis PowerShell :

```powershell
docker exec ecommerce-clickstream-analytics-airflow-scheduler-1 `
  airflow dags unpause clickstream_pipeline
```

Puis remplacer la date par une partition réellement presente :

```powershell
docker exec ecommerce-clickstream-analytics-airflow-scheduler-1 `
  airflow dags trigger clickstream_pipeline `
  --conf '{\"process_date\":\"2026-12-15\"}'
```

---

## 16. Verification des sorties

### Kafka

```powershell
docker exec kafka /opt/kafka/bin/kafka-topics.sh `
  --bootstrap-server localhost:9092 `
  --describe --topic evenements_web
```

### Bronze

```powershell
docker exec namenode hdfs dfs -ls -R /bronze/evenements_web
```

### Silver

```powershell
docker exec namenode hdfs dfs -ls -R /silver/airflow
```

### Rejects

```powershell
docker exec namenode hdfs dfs -ls -R /rejects/airflow
```

### Gold

```powershell
docker exec namenode hdfs dfs -ls -R /gold/airflow
```

### ML

```powershell
docker exec namenode hdfs dfs -ls -R /ml/airflow
```

### PostgreSQL

```powershell
docker exec clickstream-analytics-postgres psql `
  -U postgres -d analytics `
  -c "SELECT * FROM daily_metrics;"
```

---

## 17. Controles et fiabilite

Le projet contient plusieurs gardes de fiabilité.

### Descriptions explicites

Les schémas Spark sont defines explicitement pour éviter qu'un mauvais type soit
deviné automatiquement.

### Controle de la presence des donnees

Airflow vérifie que la partition Bronze existe avant de lancer les traitements.

### Empreinte de données

Une empreinte SHA-256 est enregistrée pour empêcher les modifications silencieuses
de Bronze pendant le pipeline.

### Controle des résultats

Les tables Hudi sont vérifiées par la présence de :

- `hoodie.properties` ;
- un commit ou un replacecommit.

Les artefacts ML sont vérifiés par leurs chemins `_SUCCESS`.

### Controle PostgreSQL

Le nombre de lignes Hudi est comparé au nombre de lignes inséré dans PostgreSQL.

### Transactions

L'export PostgreSQL utilise une transaction globale. Si une table échoue, la
transaction est annulée.

### Tracabilité

Kafka fournit topic, partition et offset. HDFS fournit les chemins par date.
Airflow fournit les logs des tâches. PostgreSQL fournit les données exportées.

---

## 18. Depannage

### Docker Desktop indique que le daemon est inaccessible

Demarrer Docker Desktop, attendre que le moteur Linux soit actif, puis :

```powershell
docker info
```

### HDFS reste unhealthy

Attendre la sortie du safe mode :

```powershell
docker exec namenode hdfs dfsadmin -safemode get
docker exec namenode hdfs dfsadmin -report
```

Redémarrer seulement HDFS si nécessaire :

```powershell
docker restart namenode datanode
```

### Kafka UI ne démarre pas

```powershell
docker compose restart kafka-ui
docker compose logs kafka-ui
```

### Airflow affiche une erreur de mot de passe PostgreSQL

La base peut avoir été initialisée avec une ancienne valeur `.env`.

Synchroniser manuellement le mot de passe avec la variable courante, sans supprimer
le volume :

```powershell
docker compose up -d airflow-postgres
docker exec ecommerce-clickstream-analytics-airflow-postgres-1 psql `
  -U postgres -c "ALTER USER airflow PASSWORD 'nouveau_mot_de_passe';"
docker compose restart airflow-webserver airflow-scheduler
```

Ne jamais afficher le mot de passe en clair dans les notes Git, captures d'écran ou
issues.

### Airflow indique un problème de droits dans `logs`

Le dossier `parts/partie4-orchestration/airflow/logs` doit être accessible au conteneur.

Dans l'environnement actuel, les conteneurs Airflow peuvent avoir été lancés en
utilisateur root pour corriger le montage Windows.

### L'interface Airflow reste vide

Attendre deux minutes puis consulter les logs :

```powershell
docker logs --tail 100 ecommerce-clickstream-analytics-airflow-webserver-1
docker logs --tail 100 ecommerce-clickstream-analytics-airflow-scheduler-1
```

Le nombre de workers peut être réduit en cas de manque de mémoire.

### Un DAG reste queued

Verifier que le DAG est depause :

```powershell
docker exec ecommerce-clickstream-analytics-airflow-scheduler-1 `
  airflow dags unpause clickstream_pipeline
```

Vérifier aussi que `process_date` correspond à une partition Bronze.

### Le spark-submit échoue

Commencer par consulter les logs Airflow. Si l'image Spark manque :

```powershell
docker compose build spark
```

### Les données sont déjà présentes

Ne pas supprimer les volumes et ne pas relancer aveuglement le producteur.

Les données persistantes peuvent être observées avec :

```powershell
docker exec namenode hdfs dfs -ls -R /
```

La suppression est a reserver aux environnements de test et doit etre explicitement
intentionnelle.

---

## 19. Limites du projet

### Source e-commerce historique

Le fichier couvre principalement une donnée historique. La date d'evenement peut
etre différente de la date d'ingestion.

### Dédoublonnage métier

Le projet ne possède pas d'identifiant métier unique pour chaque clic. Deux actions
identiques aux neuf champs sont considérées comme le même evenement.

### Tunnel sans identité produit

Le tunnel indique une progression dans une session, pas nécessairement sur le même
produit.

### Cohortes limitées

Une seule journée observee ne permet pas de calculer une rétention J+1, J+7 ou J+30.

### Valeur d'achat

La somme des prix est une mesure observee. Elle ne remplace pas les règles comptables
de la vente réelle.

### Machine Learning

Le modele dépend fortement de la période observee. Il peut avoir un rappel élevé avec
beaucoup de faux positifs. Ses probabilités ne sont pas calibrées comme des probabilités
financières ou clients certifiées.

### Ressources locales

L'exécution sur Docker Desktop reste limitée par la RAM et le CPU disponibles.
Spark utilise volontairement `local[2]` pour réduire l'usage des ressources.

---

## 20. Deux parcours d'execution

Le projet contient deux approches complémentaires.

### Parcours manuel

Ce parcours lance directement les scripts :

- Kafka vers Bronze ;
- Bronze vers Silver ;
- Silver vers Gold ;
- analyses Partie 3 ;
- ML.

Il est utile pour comprendre et valider chaque étape séparément.

### Parcours Airflow

Ce parcours execute le flux complet via le DAG `clickstream_pipeline` :

- Bronze ;
- Silver ;
- Rejects ;
- Gold Hudi ;
- ML ;
- PostgreSQL.

Il est le parcours recommande pour une exécution répétable.

Les deux parcours peuvent lire les mêmes données Bronze, à condition d'utiliser des
chemins de sorties séparés ou de respecter les conditions de non écrasement.

---

## 21. Vocabulaire essentiel

| Terme | Explication simple |
|---|---|
| Événement | une action utilisateur, par exemple view ou purchase |
| Session | un ensemble d'actions partageant le même `user_session` |
| Topic | canal Kafka qui transporte les événements |
| Partition | subdivision Kafka permettant le parallélisme |
| Offset | position d'un message dans une partition Kafka |
| Lag | nombre de messages restant a traiter |
| Bronze | données brutes de collecte |
| Silver | données nettoyees, dedoublonnees et validees |
| Gold | agrégations prêtes pour l'analyse |
| Reject | evenement invalide ou rejeté |
| Hudi | format de table prenant en charge les mises a jour et commits |
| COW | Copy-On-Write : chaque version remplace les fichiers concernés |
| DAG | graphe de tâches planifié par Airflow |
| T0 | premier point d'observation utilisé par le modèle |
| Label | valeur que le ML essaie de prédire |
| Train | données utilisées pour apprendre |
| Test | données utilisées pour mesurer le modèle |
| Feature | variable explicative du modèle |
| Superset | outil de création de tableaux de bord |

---

## 22. Séquence minimale pour comprendre le projet

Pour un lecteur découvrant le dépôt, la lecture est recommandée dans cet ordre :

1. lire ce rapport ;
2. ouvrir `README.md` pour les chemins opérationnels ;
3. ouvrir `docker-compose.yml` pour identifier les services ;
4. ouvrir `producer_flux.py` pour comprendre la source des données ;
5. ouvrir `kafka_to_bronze_streaming.py` pour comprendre Kafka vers HDFS ;
6. ouvrir `bronze_to_silver.py` pour comprendre les règles de nettoyage ;
7. ouvrir `silver_to_gold.py` pour comprendre les indicateurs ;
8. ouvrir `gold_core_hudi.py` et `gold_analytics_hudi.py` ;
9. ouvrir `ml_purchase_prediction.py` ;
10. ouvrir `clickstream_pipeline.py` ;
11. ouvrir `pipeline_utils.py` ;
12. ouvrir `export_gold_to_postgres.py` ;
13. importer et consulter le dashboard Superset.

Cette progression suit exactement les grandes zones du pipeline :

```text
Source -> Kafka -> Bronze -> Silver -> Gold -> ML -> PostgreSQL -> Superset
```

---

## 23. Conclusion

Ce projet est une démonstration complète d'une architecture analytique Big Data
appliquée au parcours client e-commerce.

Sa valeur réside dans l'assemblage cohérent des technologies :

- Kafka collecte ;
- HDFS conserve ;
- Spark transforme ;
- Hudi versionne ;
- Airflow orchestre ;
- MLlib estime ;
- PostgreSQL structure ;
- Superset visualise.

Le projet ne doit pas être compris comme une simple série de scripts indépendants.
Il s'agit d'une chaîne de traitement dans laquelle chaque sortie devient l'entrée
de la zone suivante, avec des controles de validité, des versions de données et des
mécanismes de relance.
