# E-commerce Clickstream Analytics

Projet Big Data d'analyse du parcours client e-commerce, de la publication des
événements dans Kafka jusqu'aux indicateurs et tableaux de bord.

## Architecture en bref

```text
CSV -> producteur Python -> Kafka -> Spark -> HDFS Bronze
                                      -> Silver -> Gold / ML
                                                  -> PostgreSQL -> Superset
                              Airflow orchestre les traitements
```

## Démarrage

Prérequis : Docker Desktop et PowerShell.

```powershell
powershell -ExecutionPolicy Bypass -File .\start_analytics.ps1
```

Le script démarre et initialise l'environnement, mais **n'envoie pas de données**.
Pour envoyer l'échantillon complet dans Kafka, exécuter explicitement :

```powershell
docker compose run --rm producteur
```

Cette commande envoie jusqu'à 200 000 événements. Ne pas la relancer sans raison :
Kafka ajoute les nouveaux messages à ceux déjà présents.

## Organisation du dépôt

```text
parts/
  partie1-kafka/             Producteur Python, exemples et données source
  partie2-ingestion/         Kafka vers Bronze, Bronze vers Silver et tests
  partie3-analytics/         Gold, sessions, cohortes, ML et expériences
  partie4-orchestration/     Airflow, export PostgreSQL et Superset
infrastructure/
  hadoop/config/              Configuration HDFS partagée
  spark/                     Image et dépendances Spark partagées
docs/
  operations/                Procédures et guide utilisateur
  partie1/                   Notes sur le jeu de données
  partie3/                   Documentation Partie 3
  reports/                   Rapport projet en Markdown et LaTeX
  oral/                      Guide de préparation à l'oral
docker-compose.yml           Assemblage de l'environnement local
```

## Documentation

- [Procédure complète de démarrage et d'utilisation](docs/operations/PROCEDURE_COMPLETE.md)
- [Guide complet du projet](docs/operations/GUIDE_UTILISATION_COMPLET.md)
- [Rapport détaillé du projet](docs/reports/RAPPORT_PROJET_COMPLET.md)
- [Rapport détaillé au format LaTeX](docs/reports/RAPPORT_PROJET_COMPLET.tex)
- [Guide oral de la Partie 1 — Kamal Ennaji](docs/oral/GUIDE_ORAL_PARTIE1_KAMAL.tex)
- [Documentation de la Partie 3](docs/partie3/README_PARTIE3.md)

## Interfaces locales

| Service | Adresse |
|---|---|
| Kafka UI | http://localhost:8080 |
| Airflow | http://localhost:8081 |
| Superset | http://localhost:8088 |
| HDFS NameNode | http://localhost:9870 |

Les services et leurs chemins de construction/montage sont assemblés dans
[docker-compose.yml](docker-compose.yml). Les données persistantes résident dans
des volumes Docker. Ne pas exécuter `docker compose down -v` sauf si leur
suppression est intentionnelle.
