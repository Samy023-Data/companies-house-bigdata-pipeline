# Pipeline Big Data Lakehouse, Streaming & Data Catalogue — Registre d'Entreprises (PySpark, Kafka, Airflow, MySQL, FastAPI, Streamlit)

[![CI](https://github.com/Samy023-Data/companies-house-bigdata-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/Samy023-Data/companies-house-bigdata-pipeline/actions/workflows/ci.yml) ![Python](https://img.shields.io/badge/Python-3.10+-3776AB?logo=python&logoColor=white) ![PySpark](https://img.shields.io/badge/PySpark-3.5-E25A1C?logo=apachespark&logoColor=white) ![Kafka](https://img.shields.io/badge/Apache%20Kafka-Streaming-231F20?logo=apachekafka&logoColor=white) ![Airflow](https://img.shields.io/badge/Airflow-Orchestration-017CEE?logo=apacheairflow&logoColor=white) ![FastAPI](https://img.shields.io/badge/FastAPI-REST%20API-009688?logo=fastapi&logoColor=white) ![Streamlit](https://img.shields.io/badge/Streamlit-Cockpit%201--Clic-FF4B4B?logo=streamlit&logoColor=white) ![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)

---

## 1. Problématique métier & Objectif du projet

### Le problème de départ (l'existant avant optimisation)
Dans le secteur de l'**intelligence économique et de la vérification diligente (Due Diligence / KYC)**, les équipes Data doivent collecter, fiabiliser et croiser des **registres légaux d'entreprises massifs** (plusieurs gigaoctets, millions d'entités, 55+ colonnes, structures imbriquées et mises à jour continues).

L'architecture existante se heurtait à 4 limites concrètes (les **4V du Big Data**) :
- **Volume & lenteur** : fichiers CSV multi-Go impossibles à ouvrir dans Excel, traitements classiques dépassant 10 minutes par étape.
- **Coût & rigidité** : dépendance à des outils propriétaires coûteux et peu modulaires.
- **Véracité & gouvernance** : lignes corrompues ou colonnes décalées capables de faire échouer un chargement SQL complet, sans table de quarantaine ni dictionnaire centralisé de métadonnées.
- **Automatisation incomplète** : manque d'un flux bout-en-bout où un simple déclenchement (*en un clic* ou planifié) ingère un lot, le nettoie, contrôle sa qualité et alimente automatiquement les tables décisionnelles.

### Objectif du projet (POC Lakehouse + Data Catalogue)
Concevoir, implémenter et **prouver par un POC fonctionnel** qu'une architecture **Data Lake / Lakehouse (Medallion) 100 % open-source** permet d'optimiser ce système de bout en bout :
1. **Automatiser l'ingestion & le traitement en « 1 clic »** : flux simulés/temps réel via **Apache Kafka** (micro-batches), nettoyage & modélisation distribués via **PySpark**, chargement en **schéma en étoile MySQL**, le tout orchestré et monitoré par **Apache Airflow**.
2. **Garantir la qualité et la gouvernance (Data Catalogue)** : pré-check automatique de schéma, dictionnaire centralisé (`MetaField`), lignage (*data lineage* Bronze → Gold), table de quarantaine dédiée aux rejets et **Data Quality Gate** (seuil minimal de 95 %).
3. **Rendre l'optimisation visible et testable immédiatement** : un **cockpit interactif Streamlit + API FastAPI** permettant de lancer un micro-batch en un clic, de voir les **5 tables SQL Gold** et la quarantaine se remplir en direct, et d'exploiter le **reporting KYC** sans aucune licence propriétaire.

> **Confidentialité & données publiques :** Ce dépôt est issu d'une démarche d'optimisation d'architecture Big Data et de Data Catalogue menée en contexte professionnel (intelligence économique / KYC). Pour garantir une **confidentialité totale**, le projet est **100 % anonymisé** et s'appuie exclusivement sur un extrait du registre public britannique **UK Companies House** (*Open Government Licence v3.0*).

---

## 2. Avant vs Après : ce que prouve l'architecture

| Dimension | Avant (système classique / manuel) | Après (POC Lakehouse Open-Source + Data Catalogue) |
|---|---|---|
| **Ingestion & Vélocité** | Chargements monolithiques lents (>10 min/étape) | **Micro-batches incrémentaux** (Kafka → Spark) + UPSERT idempotents |
| **Qualité & Rejets** | Un champ corrompu bloque tout le pipeline | **Quarantaine automatique** (`quarantine_rejects`) + **DQ Gate ≥ 95 %** |
| **Modélisation analytique** | Table plate 55 colonnes (4 SIC + 20 colonnes d'anciens noms) | **Modèle en étoile SQL (5 tables)** avec *unpivot* distribué SIC & historique KYC |
| **Gouvernance** | Règles dispersées dans des scripts | **Data Catalogue centralisé** (métadonnées, scan de contrat, *data lineage*) |
| **Exploitation & Pilotage** | Scripts manuels sans visibilité temps réel | **Airflow + API FastAPI + Cockpit Streamlit « 1 clic »** (remplissage live + KYC) |
| **Architecture logicielle** | Scripts monolithiques couplés | **Pattern Repository / Service** découplé, testable (`unittest`) et vérifié par **CI** |

---

## 3. Chiffres clés vérifiés (exécution sur l'extrait UK Companies House)

| Indicateur | Valeur mesurée |
|---|---|
| **Contrat source scanné (Data Catalogue)** | **1 000 entreprises** × **55 colonnes** (`VALID_CONTRACT`, 0 colonne obligatoire manquante) |
| **Conformité Data Quality (Silver)** | **99,2 %** (`992` entités valides · `8` anomalies isolées en quarantaine : `7` numéros invalides, `1` statut invalide) |
| **Entrepôt en étoile (Gold — 5 tables)** | `dim_company`: **992** · `dim_address`: **992** · `dim_sic_codes`: **1 275** · `dim_previous_names`: **250** · `fact_company_filings`: **992** |
| **Statuts légaux validés (KYC)** | **83,2 %** `Active` (825) · **11,4 %** `Liquidation` (113) · **5,3 %** `Proposal to Strike off` (53) · `1` `Voluntary Arrangement` |
| **Forme juridique & pôle géographique #1** | **Private Limited Company** (**84,4 %**) · **London** (**212** entreprises au total · **179** actives) · pic d'incorporations en **2023** (96) |
| **Traçabilité KYC (multi-renommages)** | Jusqu'à **10 anciens noms** reconstitués pour une même société via l'*unpivot* `dim_previous_names` |

---

## 4. Aperçus visuels (Remplissage incrémental, Qualité Medallion & Reporting Gold)

![Remplissage incrémental des tables Gold par micro-batches](images/incremental_microbatches_gold.png)

> **Ce que ce graphique prouve :** L'architecture absorbe le registre par micro-batches successifs (`5 × 200` lignes) sans dupliquer les clés ni saturer la mémoire — les 5 tables du schéma en étoile se remplissent en continu (`1 275` codes SIC, `992` entités, `250` anciens noms) à un débit de **4 200 à 9 800 lignes/s**, tout en isolant automatiquement les **8 anomalies** en quarantaine. **Conclusion :** Le POC valide qu'une ingestion incrémentale automatisée (Kafka + Spark + Airflow) remplace avantageusement un chargement monolithique lent.

![Contrôle qualité Medallion et profil des entreprises](images/medallion_quality_overview.png)

> **Ce que ce graphique prouve :** Après nettoyage Silver et quarantaine des 8 lignes mal délimitées, la table Gold `dim_company` est totalement débarrassée des statuts corrompus présents dans le CSV brut. **Conclusion :** Les équipes KYC obtiennent une lecture fiable du risque — **83,2 %** d'entités actives, mais **16,7 %** déjà en liquidation ou en procédure de radiation (*Proposal to Strike off*), signal d'alerte prioritaire en due diligence.

![Dynamique des créations et concentration géographique UK](images/gold_analytics_uk.png)

> **Ce que ce graphique prouve :** Les dates UK (`dd/MM/yyyy`) converties en ISO et les adresses normalisées rendent l'entrepôt Gold immédiatement requêtable en BI (Power BI / Streamlit) sans retraitement manuel. **Conclusion :** On repère en un coup d'œil l'accélération récente des créations (pic en **2023**) et la concentration sur **London** (**212** entités), prouvant que le pipeline délivre une donnée directement exploitable par le métier.

---

## 5. Architecture globale (Lakehouse Medallion + Streaming + Data Catalogue)

```mermaid
flowchart LR
    CSV["Source CSV<br/>UK Companies House<br/>(55 colonnes)"] --> SCAN["Data Catalogue<br/>Scan & Pré-check<br/>de schéma"]
    SCAN --> BRONZE["Bronze Layer<br/>Parquet / Kafka Topic<br/>companies.events"]
    BRONZE --> SILVER["Silver Layer (PySpark / Service)<br/>Nettoyage, dates ISO,<br/>déduplication"]
    SILVER -->|Anomalies détectées| QUAR["Quarantine Table<br/>quarantine_rejects<br/>(motifs explicites)"]
    SILVER --> DQ{"Data Quality Gate<br/>PK unique & validité >= 95%"}
    DQ -->|PASS| GOLD["Gold Layer (SparkSQL / Repo)<br/>Modèle en Étoile (5 tables)<br/>+ Unpivot SIC & PreviousNames"]
    GOLD -->|JDBC / SQL| DW[("Data Warehouse<br/>MySQL 8 / SQLite")]
    DW --> API["FastAPI REST API<br/>/batches · /catalog<br/>/companies · /analytics"]
    DW --> APP["Cockpit Streamlit 1-Clic<br/>Pilotage Live · Catalogue<br/>Reporting KYC"]
    AIRFLOW["Apache Airflow 2.x<br/>DAG planifié & logs"] -.->|Orchestre| BRONZE
    AIRFLOW -.-> DQ
    AIRFLOW -.-> GOLD
```

### Modèle en Étoile (Gold Layer — 1 table de faits + 4 dimensions)

```mermaid
erDiagram
    dim_company ||--|| fact_company_filings : "company_number"
    dim_company ||--|| dim_address : "company_number"
    dim_company ||--o{ dim_sic_codes : "1..4 activités SIC"
    dim_company ||--o{ dim_previous_names : "0..10 anciens noms KYC"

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

### Défis techniques rencontrés & solutions d'ingénierie apportées
- **Compatibilité Spark ↔ Kafka & erreurs `NoBrokerAvailable`** : alignement strict des versions Spark 3.5 / Kafka 3.7 KRaft et configuration réseau Docker explicite (`KAFKA_CFG_ADVERTISED_LISTENERS`).
- **Stress-test CPU/RAM & goulot de transformation** : découpage en micro-batches incrémentaux et écriture JDBC native en batch (`batchsize=5000`, `rewriteBatchedStatements=true`) évitant tout `.toPandas()` en mémoire driver.
- **Lignes corrompues & décalages de colonnes** : isolation systématique dans `quarantine_rejects` sans interrompre le lot, avec validation regex sur `CompanyNumber` et référentiel strict des statuts.
- **Découplage & maintenabilité (Pattern Repository / Service)** : séparation nette entre la persistance SQL (`src/repositories/warehouse_repo.py`), la logique métier (`src/services/pipeline_service.py`), la gouvernance (`src/catalog/metadata_catalog.py`) et les couches d'exposition (`api/`, `app/`, `dags/`).

---

## 6. Structure du dépôt

```text
companies-house-bigdata-pipeline/
├── api/
│   └── main.py                         # API REST FastAPI (10 endpoints : pilotage, catalogue, KYC)
├── app/
│   └── streamlit_app.py                # Cockpit interactif 1-clic (Lakehouse, Catalogue, Reporting KYC)
├── src/
│   ├── config.py                       # Configuration externalisée (.env)
│   ├── schemas.py                      # Schéma PySpark explicite (55 colonnes) & règles métier
│   ├── local_runner.py                 # Exécuteur CLI autonome Python 3 + SQLite
│   ├── catalog/
│   │   └── metadata_catalog.py         # Data Catalogue (MetaField, scan pré-check, data lineage)
│   ├── repositories/
│   │   └── warehouse_repo.py           # Pattern Repository : DDL, UPSERT Gold, quarantaine, requêtes KYC
│   ├── services/
│   │   └── pipeline_service.py         # Pattern Service : micro-batches incrémentaux, DQ Gate, throughput
│   ├── etl/
│   │   ├── bronze_to_silver.py         # Nettoyage distribué PySpark & quarantaine
│   │   ├── data_quality.py             # Contrôles DQ automatisés & rapport JSON
│   │   └── silver_to_gold_mysql.py     # Modèle en étoile SparkSQL + écriture JDBC MySQL
│   └── streaming/
│       ├── kafka_producer.py           # Producteur JSON vers le topic Kafka `companies.events`
│       └── spark_kafka_consumer.py     # Consommateur PySpark Structured Streaming
├── dags/
│   └── companies_house_etl_dag.py      # DAG Apache Airflow 2.x
├── sql/
│   ├── 01_schema_star.sql              # DDL MySQL 8 du modèle en étoile (5 tables + index + FK)
│   └── 02_analytics_queries.sql        # 7 requêtes SQL analytiques KYC & risque
├── data/sample/
│   └── companies_house_sample.csv      # Extrait public (1 000 entreprises UK Companies House)
├── images/                             # Visuels générés sur les données réelles
├── tests/
│   ├── test_pipeline.py                # Tests end-to-end Medallion & Kafka
│   └── test_lakehouse_service.py       # Tests Data Catalogue, micro-batches, Repository & FastAPI
├── .github/workflows/ci.yml            # CI GitHub Actions (Python 3.11/3.12, tests & DQ Gate)
├── Dockerfile.app                      # Image conteneurisée du cockpit Streamlit / API FastAPI
├── docker-compose.yml                  # Stack Big Data complète (MySQL 8, Kafka, Spark, Airflow)
├── Makefile                            # Raccourcis d'exécution
├── requirements.txt                    # Dépendances stack Big Data (PySpark, Kafka, MySQL)
└── requirements-app.txt                # Dépendances Cockpit Streamlit & API FastAPI
```

---

## 7. Démarrage rapide

### Option A — Cockpit interactif « 1 clic » & API FastAPI (recommandé pour tester en 30 secondes)

```bash
pip install -r requirements-app.txt

# 1. Lancer le cockpit interactif (cliquer sur "▶ 1 micro-batch" pour voir les 5 tables Gold se remplir)
streamlit run app/streamlit_app.py

# 2. Ou lancer l'API REST FastAPI (Swagger interactif sur http://localhost:8000/docs)
uvicorn api.main:app --reload --port 8000
```

### Option B — Exécution CLI autonome & tests unitaires (Python 3 uniquement, 0 dépendance)

```bash
python3 src/local_runner.py
python3 -m unittest discover -s tests -v
```

### Option C — Stack complète Big Data avec Docker Compose (PySpark + MySQL + Kafka + Airflow)

```bash
cp .env.example .env
docker compose up -d
pip install -r requirements.txt

# Pipeline batch PySpark (ou déclenchement via Airflow UI sur http://localhost:8085)
make etl-silver && make etl-dq && make etl-gold

# Streaming temps réel Kafka + PySpark Structured Streaming
make stream-consume
make stream-produce
```
