# TP Note Airflow - Data Platform Sante Publique ARS Occitanie

## Auteur

- Nom : HAjli
- Prenom : AYmane
- Formation : M2 Dev,Big data & IA
- Date : 13/04/2026


## Prerequis

- Docker Desktop >= 4.0
- Docker Compose >= 2.0
- Python >= 3.11 (tests locaux)

## Instructions de deploiement

### 1. Demarrage de la stack

```bash
echo "AIRFLOW_UID=$(id -u)" > .env
docker compose up -d
docker compose ps
```

### 2. Configuration des connexions et variables Airflow

- Connection `postgres_ars` :
  - Type : `Postgres`
  - Host : `postgres-ars`
  - Port : `5432`
  - Schema : `ars_epidemio`
  - Login : `postgres`
  - Password : `postgres`
- Variables :
  - `semaines_historique` : `12`
  - `seuil_alerte_incidence` : `150`
  - `seuil_urgence_incidence` : `500`
  - `seuil_alerte_zscore` : `1.5`
  - `seuil_urgence_zscore` : `3.0`
  - `departements_occitanie` : `["09","11","12","30","31","32","34","46","48","65","66","81","82"]`
  - `syndromes_surveilles` : `["GRIPPE","GEA","SG","BRONCHIO","COVID19"]`
  - `archive_base_path` : `/data/ars`

### 3. Demarrage du pipeline

```bash

docker compose exec -T airflow-webserver airflow dags list

docker compose exec -T airflow-webserver airflow dags test ars_epidemio_dag 2024-01-08
```

## Architecture des donnees

- Donnees brutes : `/data/ars/raw/<annee>/<semaine>/sursaud_<semaine>.json`
- Indicateurs calcules : `/data/ars/indicateurs/indicateurs_<semaine>.json`
- Rapports : `/data/ars/rapports/<annee>/<semaine>/rapport_<semaine>.json`
- Base PostgreSQL `ars_epidemio` :
  - `syndromes`
  - `departements`
  - `donnees_hebdomadaires`
  - `indicateurs_epidemiques`
  - `rapports_ars`

## Decisions techniques

- Airflow 2.8 + CeleryExecutor pour separation scheduler/worker.
- Pipeline idempotent via `ON CONFLICT DO UPDATE`.
- Archivage partitionne pour faciliter rejeu et audit.
- Parametres sensibles externalises dans Connections/Variables Airflow.

## Difficultes rencontrees et solutions

- Permissions volume `/data/ars` dans les conteneurs : correction des droits en ecriture.
- Compatibilite Python 3.8 Airflow : adaptation des annotations pour import runtime.
- Coherence semaine de persistance : alignement sur la semaine du run pour les tables.

