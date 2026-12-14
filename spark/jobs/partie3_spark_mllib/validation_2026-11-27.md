# Validation historique — prototype individuel

Les résultats ci-dessous correspondent à la version du 27 novembre 2026. Ils sont conservés pour la traçabilité et ne décrivent pas une nouvelle exécution du package réorganisé. Les chemins de scripts sont ceux de la version historique ; les points d’entrée compatibles sont conservés.

## Resultats de validation - 27/11/2026

### Environnement

- Apache Kafka 3.8.0
- Hadoop HDFS 3.5.0
- Apache Spark et PySpark 3.5.1
- Python 3.11.18
- Java 17
- NumPy 1.26.4
- Apache Hudi 0.15.0

### Ingestion et preparation des donnees

| Indicateur | Resultat |
|---|---:|
| Evenements produits | 200000 |
| Evenements confirmes par Kafka | 200000 |
| Erreurs de production | 0 |
| Lag Kafka final | 0 |
| Evenements Silver initiaux | 200000 |
| Evenements rejetes | 0 |
| Doublons metier supprimes | 138 |
| Evenements apres nettoyage | 199862 |
| Consultations | 193355 |
| Ajouts au panier | 2868 |
| Achats | 3639 |
| Sessions reconstruites | 47699 |
| Utilisateurs distincts | 38440 |

### Tunnel de conversion

| Etape | Nombre de sessions |
|---|---:|
| Consultation | 47676 |
| Consultation puis panier | 1786 |
| Consultation puis panier puis achat | 1000 |

- Consultation vers panier : 3.75 %
- Panier vers achat : 55.99 %
- Conversion globale du tunnel : 2.10 %

### Analyse des cohortes

La cohorte du 01/10/2019 contient 38440 utilisateurs.
La retention a J0 est de 100 %.
L'echantillon ne couvre qu'une seule date, ce qui ne permet
pas de mesurer la retention a J+1 et au-dela.

### Machine Learning - Regression logistique

Le modele utilise les informations disponibles au debut
de la session pour predire un achat ulterieur.

| Indicateur | Resultat |
|---|---:|
| Sessions entrainement | 38248 |
| Sessions test | 9410 |
| Accuracy | 45.73 % |
| Precision | 7.79 % |
| Recall | 66.88 % |
| F1-score | 13.95 % |
| AUC-ROC | 0.5745 |
| AUC-PR | 0.0778 |
| Vrais positifs | 414 |
| Vrais negatifs | 3889 |
| Faux positifs | 4902 |
| Faux negatifs | 205 |

Le modele est fonctionnel mais presente un pouvoir
predictif limite. La ponderation des classes favorise
le rappel au prix d'un nombre eleve de faux positifs.

### Tables Silver et Gold

| Table | Nombre de lignes |
|---|---:|
| silver/events | 199862 |
| silver/sessions | 47699 |
| gold/daily_metrics | 1 |
| gold/conversion_metrics | 1 |
| gold/product_performance | 30223 |
| gold/category_performance | 522 |
| gold/cohort_metrics | 1 |

Les sept tables ont ete creees et relues avec succes
aux formats Parquet et Apache Hudi.

### Chemins HDFS valides localement

- Source : /silver/evenements_web/date=2026-11-27
- Parquet : /partie3/parquet-v1
- Hudi : /partie3/hudi-v1
- Modele : /partie3/parquet-v1/ml/model
- Metriques ML : /partie3/parquet-v1/ml/metrics
- Predictions : /partie3/parquet-v1/ml/predictions

### Tests et validation

- Bronze vers Silver : 5/5
- Silver vers Gold : 9/9
- Partie 3 Spark et MLlib : 6/6
- Total : 20/20 tests reussis
- Duree : 29.111 secondes
- Erreurs : 0
- Echecs : 0

Le test Upsert Hudi sur une table independante confirme
la modification, l'insertion, l'absence de doublons
et la creation de deux commits.

Script : spark/jobs/partie3_hudi_upsert_demo.py

### Integration collective

Les chemins de stockage sont a coordonner avec les
modules HDFS/Hudi et Airflow/Superset.

Le traitement complet a ete valide localement.
L'orchestration quotidienne et les mises a jour
incrementales des tables analytiques restent a valider
lors de l'integration collective.
