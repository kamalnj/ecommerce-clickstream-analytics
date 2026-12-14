
# Résultats de validation — Partie 3 : Spark SQL, Hudi et MLlib

**Responsable : EL BARKAOUI Akram**

## 1. Environnement technique

- Hadoop HDFS 3.5.0
- Apache Spark et PySpark 3.5.1
- Python 3.11.18
- Java 17
- NumPy 1.26.4
- Apache Hudi 0.15.0

## 2. Analyses Spark SQL

Les traitements sont réalisés à partir des données Silver préparées par la partie 2.

### Reconstruction des sessions

| Indicateur | Résultat |
|---|---:|
| Événements Silver exploités | 199 862 |
| Consultations | 193 355 |
| Ajouts au panier | 2 868 |
| Événements d'achat | 3 639 |
| Sessions reconstruites | 47 699 |
| Utilisateurs distincts | 38 440 |
| Durée moyenne observée des sessions | 245,79 s |

Les événements sont regroupés par utilisateur et par session afin de calculer les indicateurs de visite.

### Tunnel de conversion

| Étape | Nombre de sessions |
|---|---:|
| Consultation | 47 676 |
| Consultation puis panier | 1 786 |
| Consultation puis panier puis achat | 1 000 |

- Consultation vers panier : 3,75 %
- Panier vers achat : 55,99 %
- Conversion globale : 2,10 %
- Abandon entre consultation et panier : 96,25 %
- Abandon entre panier et achat : 44,01 %

Les étapes du tunnel doivent respecter l'ordre chronologique au sein de la même session et de la même journée.

Ces résultats correspondent à l'analyse individuelle. Le calcul Gold Core collectif utilise un regroupement différent et obtient 47 674 sessions avec consultation, avec les mêmes taux arrondis.

### Analyse des cohortes

La cohorte du 01/10/2019 contient 38 440 utilisateurs.

Le taux de rétention à J0 est de 100 %. Les données couvrent une seule journée, ce qui ne permet pas de mesurer la rétention à J+1 et au-delà.

### Analyse des produits et catégories

Les traitements permettent de calculer les consultations, les ajouts au panier, les achats et la somme des prix des événements d'achat par produit et par catégorie.

## 3. Stockage des résultats avec Apache Hudi

Les résultats des analyses du prototype individuel ont été enregistrés et relus aux formats Parquet et Apache Hudi.

| Résultat analytique | Nombre de lignes |
|---|---:|
| sessions | 47 699 |
| daily_metrics | 1 |
| conversion_metrics | 1 |
| product_performance | 30 223 |
| category_performance | 522 |
| cohort_metrics | 1 |

Dans le prototype individuel, les sessions sont enregistrées dans `silver/sessions` et les cinq autres résultats dans `gold/`.

Dans le pipeline collectif, les six tables analytiques sont regroupées dans Gold Hudi :

- Gold Core : daily_metrics, conversion_metrics, product_performance et category_performance.
- Gold Analytics : sessions et cohort_metrics.

Les tables collectives utilisent le mode Copy-on-Write et l'opération `insert_overwrite` pour remplacer les partitions recalculées.

### Validation de l'opération Upsert

| Identifiant | Prix initial | Prix final |
|---|---:|---:|
| 1 | 100 | 150 |
| 2 | 200 | 200 |
| 3 | - | 300 |

Le test réalisé sur une table Hudi indépendante confirme :

- La modification d'un enregistrement existant.
- L'insertion d'un nouvel enregistrement.
- La conservation de l'enregistrement non modifié.
- L'absence de doublons.
- La présence de trois clés distinctes.
- La création de deux commits Hudi.

Script : [hudi_upsert_demo.py](hudi_upsert_demo.py).

## 4. Machine Learning — Régression logistique

L'objectif est de prédire un achat ultérieur à partir des informations disponibles au premier événement de la session.

### Répartition des données

| Indicateur | Résultat |
|---|---:|
| Sessions éligibles au Machine Learning | 47 658 |
| Sessions d'entraînement | 38 248 |
| Sessions de test | 9 410 |
| Sessions de test avec achat | 619 |
| Sessions de test sans achat | 8 791 |

La séparation Train/Test est réalisée par utilisateur avec `xxhash64` et `pmod` afin que les sessions d'un même utilisateur appartiennent au même ensemble.

### Configuration des modèles

| Paramètre | Modèle initial | Nouveau modèle |
|---|---:|---:|
| Features numériques | 5 | 13 |
| Features catégorielles | 0 | 3 |
| Dimensions finales | 5 | 138 |
| maxIter | 50 | 50 |
| regParam | 0,01 | 0,001 |
| Seuil de décision | 50 % | 7,5 % |
| Pondération des classes | Oui | Non |

Le nouveau modèle exploite également l'historique des utilisateurs, les catégories et les marques des produits.

Pour éviter le Data Leakage, seules les informations disponibles au premier événement et les anciennes sessions terminées avant celui-ci sont utilisées comme features.

### Pipeline MLlib

Le nouveau modèle utilise les étapes suivantes :

1. VectorAssembler
2. StandardScaler
3. StringIndexer
4. OneHotEncoder
5. VectorAssembler
6. LogisticRegression

### Comparaison des performances

Les deux modèles sont évalués sur les mêmes 9 410 sessions de test.

| Métrique | Modèle initial | Nouveau modèle |
|---|---:|---:|
| Accuracy | 45,73 % | 68,54 % |
| Precision achat | 7,79 % | 10,81 % |
| Recall achat | 66,88 % | 52,18 % |
| F1-score achat | 13,95 % | 17,91 % |
| AUC-ROC | 0,5745 | 0,6612 |
| AUC-PR | 0,0778 | 0,1396 |
| Vrais positifs | 414 | 323 |
| Vrais négatifs | 3 889 | 6 127 |
| Faux positifs | 4 902 | 2 664 |
| Faux négatifs | 205 | 296 |

Le nouveau modèle améliore plusieurs métriques et réduit le nombre de fausses alertes. Cependant, son Recall diminue.

Les performances restent limitées en raison notamment du déséquilibre des classes. Le seuil de 7,5 % facilite la détection des achats rares, mais son optimalité n'a pas été démontrée.

### Sauvegarde des résultats MLlib

Trois éléments sont enregistrés dans HDFS :

- `model` : PipelineModel entraîné.
- `metrics` : résultats d'évaluation.
- `predictions` : labels, prédictions et probabilités des sessions de test.

## 5. Chemins HDFS de référence

### Prototype individuel

- Source Silver : `/silver/evenements_web/date=2026-11-27`
- Résultats Parquet : `/partie3/parquet-v1`
- Résultats Hudi : `/partie3/hudi-v1`
- Modèle : `/partie3/parquet-v1/ml/model`
- Métriques : `/partie3/parquet-v1/ml/metrics`
- Prédictions : `/partie3/parquet-v1/ml/predictions`

### Pipeline collectif

Sous la racine de sortie définie lors de l'exécution :

- `gold/core`
- `gold/analytics`
- `ml/model`
- `ml/metrics`
- `ml/predictions`

## 6. Tests et validation

| Module de test | Tests réussis |
|---|---:|
| Sessions et cohortes | 7/7 |
| Préparation et prédiction MLlib | 6/6 |
| Analyses du prototype individuel | 6/6 |
| Total partie 3 | 19/19 |

Les tests vérifient les calculs analytiques, la préparation des features, la séparation des utilisateurs et la prévention des fuites d'information.

Le test Upsert Hudi est également validé sur une table indépendante.

Ces résultats correspondent aux validations locales du 27 novembre et du 9 décembre 2026, avant la réorganisation du package. Une nouvelle exécution des tests est nécessaire pour confirmer la non-régression après réorganisation.

## 7. Limites

- Données couvrant une seule journée.
- Rétention sur plusieurs jours non mesurable.
- Un seul DataNode dans l'environnement local.
- Spark exécuté en mode local[2].
- Performances prédictives encore limitées.
- Prédictions évaluées sur des sessions historiques, sans système de prédiction en temps réel.
- Généralisation du modèle sur de futures journées non validée.
