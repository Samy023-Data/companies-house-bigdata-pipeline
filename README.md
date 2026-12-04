# Pipeline Big Data Medallion & Streaming — Registre d'Entreprises (PySpark, MySQL, Kafka, Airflow)

<!-- PORTFOLIO-HIGHLIGHTS:START -->
[![CI](https://github.com/Samy023-Data/companies-house-bigdata-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/Samy023-Data/companies-house-bigdata-pipeline/actions/workflows/ci.yml) ![Python](https://img.shields.io/badge/Python-3.10+-3776AB?logo=python&logoColor=white) ![PySpark](https://img.shields.io/badge/PySpark-3.5-E25A1C?logo=apachespark&logoColor=white) ![Kafka](https://img.shields.io/badge/Apache%20Kafka-Streaming-231F20?logo=apachekafka&logoColor=white) ![Airflow](https://img.shields.io/badge/Airflow-Orchestration-017CEE?logo=apacheairflow&logoColor=white) ![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)

## Chiffres clés (exécution vérifiée sur extrait UK Companies House)

| Indicateur | Valeur mesurée |
|---|---|
| **Volume ingéré (Bronze)** | **1 000 entreprises** × **55 colonnes** (UK Companies House) |
| **Taux de conformité Data Quality (Silver)** | **99,2 %** (`992` valides / `8` en quarantaine : `7` numéros invalides, `1` statut invalide) |
| **Entrepôt en étoile (Gold)** | **5 tables** (`dim_company`: 992 · `dim_address`: 992 · `dim_sic_codes`: 1 275 · `dim_previous_names`: 250 · `fact_company_filings`: 992) |
| **Entreprises actives (Gold)** | **83,2 %** (`825` Active · `113` Liquidation · `53` Proposal to Strike off · `1` Voluntary Arrangement) |
| **Forme juridique dominante** | **Private Limited Company** (**84,4 %**) |
| **Premier pôle géographique UK** | **London** (**212** entreprises au total · **179** actives), pic d'incorporations en **2023** (**96** créations) |

## Aperçu visuel (Qualité Medallion & Analytics Gold)

![Contrôle qualité Medallion et profil des entreprises](images/medallion_quality_overview.png)

![Dynamique des créations et concentration géographique UK](images/gold_analytics_uk.png)
<!-- PORTFOLIO-HIGHLIGHTS:END -->


Architecture Data Engineering **100 % open-source** conçue pour collecter, nettoyer, contrôler et modéliser en entrepôt décisionnel des données massives d'entreprises (cas d'usage : **intelligence économique, conformité KYC et transparence commerciale**).

> **Contexte & Données :** Ce projet est issu d'une refonte d'architecture Data Engineering visant à remplacer des outils propriétaires coûteux par une stack distribuée open-source (*PySpark, Apache Kafka, Apache Airflow, MySQL, Docker*). Afin de garantir une **confidentialité totale**, l'ensemble du dépôt s'appuie exclusivement sur un extrait du registre public britannique **UK Companies House** (*Open Government Licence v3.0*).

---

## 1. Architecture globale (Batch Medallion + Streaming)

```mermaid
flowchart LR
    CSV["Source CSV<br/>UK Companies House<br/>(55 colonnes)"] --> BRONZE["Bronze Layer<br/>Parquet brut"]
    BRONZE --> SILVER["Silver Layer (PySpark)<br/>Nettoyage, dates ISO,<br/>déduplication"]
    SILVER -->|Lignes corrompues| QUAR["Quarantine Layer<br/>Anomalies isolées"]
    SILVER --> DQ{"Data Quality Gate<br/>Unicité PK & seuil >= 95%"}
    DQ -->|PASS| GOLD["Gold Layer (SparkSQL)<br/>Modèle en Étoile<br/>+ Unpivot SIC & PreviousNames"]
    GOLD -->|JDBC natif batch| MYSQL[("MySQL 8.0<br/>Data Warehouse")]
    AIRFLOW["Apache Airflow 2.x<br/>DAG quotidien"] -.->|Orchestre| BRONZE
    AIRFLOW -.-> DQ
    AIRFLOW -.-> GOLD

    CSV -.->|Mode temps réel| PROD["Kafka Producer<br/>(JSON Events)"]
    PROD --> KAFKA["Apache Kafka<br/>Topic: companies.events"]
    KAFKA --> STREAM["PySpark Structured<br/>Streaming + Checkpointing"]
```

---

## 2. Modèle en Étoile (Gold Layer — MySQL 8)

```mermaid
erDiagram
    dim_company ||--|| fact_company_filings : "company_number"
    dim_company ||--|| dim_address : "company_number"
    dim_company ||--o{ dim_sic_codes : "1..4 activités SIC"
    dim_company ||--o{ dim_previous_names : "0..10 anciens noms"

    dim_company {
        varchar company_number PK
        varchar company_name
        varchar company_category
        varchar company_status
        varchar country_of_origin
        varchar account_category
    }
    fact_company_filings {
        varchar company_number PK
        date incorporation_date
        date dissolution_date
        date accounts_next_due_date
        int num_mort_charges
        int num_mort_outstanding
    }
    dim_address {
        varchar company_number PK
        varchar address_line_1
        varchar post_town
        varchar county
        varchar post_code
    }
    dim_sic_codes {
        bigint sic_id PK
        varchar company_number FK
        tinyint sic_rank
        varchar sic_code
        varchar sic_description
    }
    dim_previous_names {
        bigint previous_name_id PK
        varchar company_number FK
        tinyint change_rank
        date change_date
        varchar previous_company_name
    }
```

### Choix d'ingénierie clés

- **Quarantaine automatique des anomalies :** l'échantillon public contient des lignes mal délimitées provoquant un décalage de colonnes (`CompanyNumber` invalide, `CompanyStatus` contenant une catégorie juridique). La couche Silver les isole automatiquement dans `data/quarantine/` avec un motif explicite (`INVALID_COMPANY_NUMBER`, `INVALID_COMPANY_STATUS`) sans bloquer le reste du lot.
- **Data Quality Gate :** un contrôle qualité vérifie l'unicité de la clé primaire et un taux minimal de validité (`DQ_MIN_VALID_RATE = 0.95`) avant d'autoriser le chargement dans MySQL.
- **Unpivot distribué (`stack`) :** plutôt que de stocker 4 colonnes `SICCode` et 20 colonnes `PreviousName_1..10` à plat, SparkSQL normalise ces attributs en dimensions exploitables directement en BI et en conformité (traçabilité complète jusqu'à 10 changements de dénomination).
- **Écriture JDBC distribuée :** chargement natif Spark → MySQL (`batchsize=5000`, `rewriteBatchedStatements=true`) évitant tout `.toPandas()` en mémoire driver.
- **Configuration externalisée :** aucun secret ni chemin local en dur (tout passe par `.env` / `.env.example`).

---

## 3. Résultats vérifiés sur l'échantillon public (1 000 entreprises)

Exécuté via `make demo-local` sur `data/sample/companies_house_sample.csv` :

| Indicateur | Résultat |
| :--- | :--- |
| **Lignes Bronze ingérées** | `1 000` |
| **Lignes Silver validées** | `992` (**99,20 %** — DQ Gate `PASSED`) |
| **Lignes isolées en Quarantaine** | `8` (`7 INVALID_COMPANY_NUMBER` + `1 INVALID_COMPANY_STATUS` — lignes à colonnes décalées détectées automatiquement) |
| **Lignes `dim_sic_codes` (unpivot)** | `1 275` codes d'activité normalisés |
| **Lignes `dim_previous_names` (unpivot)** | `250` changements historiques de nom (jusqu'à **10** pour une même société) |

---

## 4. Structure du dépôt

```text
companies-house-bigdata-pipeline/
├── data/
│   └── sample/
│       └── companies_house_sample.csv  # Extrait public (1 000 entreprises UK Companies House)
├── sql/
│   ├── 01_schema_star.sql              # DDL MySQL 8 du modèle en étoile (5 tables + index + FK)
│   └── 02_analytics_queries.sql        # 7 requêtes SQL analytiques (statuts, SIC, KYC, risque)
├── src/
│   ├── config.py                       # Chargement de la configuration (.env)
│   ├── schemas.py                      # Schéma PySpark explicite (55 colonnes) & règles métier
│   ├── local_runner.py                 # Mode démo autonome Python 3 + SQLite (sans Docker/JVM)
│   ├── etl/
│   │   ├── bronze_to_silver.py         # Nettoyage PySpark, parsing dates dd/MM/yyyy & quarantaine
│   │   ├── data_quality.py             # Contrôles DQ automatisés & rapport JSON
│   │   └── silver_to_gold_mysql.py     # Modèle en étoile SparkSQL + écriture JDBC MySQL
│   └── streaming/
│       ├── kafka_producer.py           # Producteur JSON vers le topic Kafka `companies.events`
│       └── spark_kafka_consumer.py     # Consommateur PySpark Structured Streaming
├── dags/
│   └── companies_house_etl_dag.py      # DAG Apache Airflow 2.x
├── tests/
│   └── test_pipeline.py                # Tests unitaires end-to-end (unittest)
├── .github/
│   └── workflows/
│       └── ci.yml                      # CI GitHub Actions (Python 3.11/3.12, tests & DQ Gate)
├── docker-compose.yml                  # Stack complète (MySQL 8, Kafka KRaft, Spark, Airflow)
├── Makefile                            # Raccourcis d'exécution
├── requirements.txt
├── .env.example
└── .gitignore
```

---

## 5. Démarrage rapide

### Option A — Mode démo local immédiat (Python 3 uniquement, sans Docker ni Spark)

Permet d'exécuter immédiatement toute la logique Medallion + Quarantaine + Data Quality + Modèle en Étoile (SQLite) et la suite de tests unitaires :

```bash
python3 src/local_runner.py
python3 -m unittest discover -s tests -v
```

### Option B — Stack complète Big Data avec Docker Compose (PySpark + MySQL + Kafka + Airflow)

```bash
# 1. Configurer l'environnement local
cp .env.example .env

# 2. Démarrer MySQL 8 (avec création auto du schéma étoile), Kafka, Spark et Airflow
docker compose up -d

# 3. Installer les dépendances Python locales
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

# 4. Lancer le pipeline batch PySpark étape par étape (ou déclencher le DAG dans Airflow :8085)
make etl-silver
make etl-dq
make etl-gold

# 5. Tester la brique Streaming Kafka + Spark Structured Streaming (dans 2 terminaux)
make stream-consume
make stream-produce
```

## Technologies utilisées

- **Traitement distribué :** Apache Spark / PySpark / SparkSQL / Structured Streaming
- **Streaming :** Apache Kafka (KRaft) & `confluent-kafka`
- **Orchestration :** Apache Airflow 2.x
- **Stockage & Modélisation :** Parquet (Medallion), MySQL 8.0 (JDBC, Modèle en Étoile), SQLite (mode démo)
- **Qualité & DevOps :** GitHub Actions CI, Docker Compose, `Makefile`, `unittest`, Data Quality Gate JSON
