"""Data Catalogue centralisé : dictionnaire de métadonnées, règles de qualité et lignage.

Implémente une gouvernance de données légère (inspirée d'une approche Data Lakehouse /
Data Catalogue) permettant de :
  1. Scanner automatiquement un fichier source CSV (pré-check de schéma).
  2. Documenter chaque champ métier (source Bronze -> règle Silver -> table Gold).
  3. Fournir le lignage complet (data lineage) et les règles de quarantaine actives.
"""

from __future__ import annotations

import csv
from dataclasses import asdict, dataclass
from pathlib import Path


@dataclass(frozen=True)
class MetaField:
    source_column: str
    silver_column: str
    gold_table: str
    gold_column: str
    data_type: str
    required: bool
    validation_rule: str
    standardization: str
    governance_tag: str


CATALOG_FIELDS: list[MetaField] = [
    MetaField(
        source_column="CompanyNumber",
        silver_column="company_number",
        gold_table="dim_company",
        gold_column="company_number",
        data_type="VARCHAR(16) PK",
        required=True,
        validation_rule="Regex ^[A-Z0-9]{6,10}$ (clé primaire unique ; rejet -> quarantine)",
        standardization="TRIM + UPPER",
        governance_tag="Identifiant Légal (PK)",
    ),
    MetaField(
        source_column="CompanyName",
        silver_column="company_name",
        gold_table="dim_company",
        gold_column="company_name",
        data_type="VARCHAR(255)",
        required=True,
        validation_rule="Non vide après nettoyage (rejet -> MISSING_COMPANY_NAME)",
        standardization="Suppression guillemets parasites & espaces multiples",
        governance_tag="Entité KYC",
    ),
    MetaField(
        source_column="CompanyStatus",
        silver_column="company_status",
        gold_table="dim_company",
        gold_column="company_status",
        data_type="VARCHAR(100)",
        required=True,
        validation_rule="Appartenance au référentiel officiel VALID_COMPANY_STATUSES",
        standardization="TRIM + contrôle référentiel strict",
        governance_tag="Risque & Conformité",
    ),
    MetaField(
        source_column="CompanyCategory",
        silver_column="company_category",
        gold_table="dim_company",
        gold_column="company_category",
        data_type="VARCHAR(120)",
        required=False,
        validation_rule="Chaîne normalisée (forme juridique)",
        standardization="TRIM",
        governance_tag="Structure Juridique",
    ),
    MetaField(
        source_column="CountryOfOrigin",
        silver_column="country_of_origin",
        gold_table="dim_company",
        gold_column="country_of_origin",
        data_type="VARCHAR(100)",
        required=False,
        validation_rule="Juridiction d'enregistrement",
        standardization="TRIM",
        governance_tag="Juridiction",
    ),
    MetaField(
        source_column="Accounts.AccountCategory",
        silver_column="account_category",
        gold_table="dim_company",
        gold_column="account_category",
        data_type="VARCHAR(80)",
        required=False,
        validation_rule="Catégorie comptable officielle (FULL, MICRO ENTITY, DORMANT...)",
        standardization="TRIM",
        governance_tag="Conformité Comptable",
    ),
    MetaField(
        source_column="RegAddress.PostTown / PostCode",
        silver_column="post_town / post_code",
        gold_table="dim_address",
        gold_column="post_town, county, country, post_code",
        data_type="VARCHAR(120)",
        required=False,
        validation_rule="Rattaché 1:1 à dim_company via company_number",
        standardization="TRIM + UPPER pour agrégations géographiques",
        governance_tag="Localisation Siège",
    ),
    MetaField(
        source_column="IncorporationDate",
        silver_column="incorporation_date",
        gold_table="fact_company_filings",
        gold_column="incorporation_date",
        data_type="DATE (ISO)",
        required=False,
        validation_rule="Format source dd/MM/yyyy valide (sinon NULL sécurisé)",
        standardization="Conversion stricte dd/MM/yyyy -> YYYY-MM-DD",
        governance_tag="Cycle de Vie",
    ),
    MetaField(
        source_column="Accounts.AccountRefDay / Month",
        silver_column="accounts_ref_day / month",
        gold_table="fact_company_filings",
        gold_column="accounts_ref_day, accounts_ref_month",
        data_type="INTEGER",
        required=False,
        validation_rule="Entier uniquement (exclusion des dates mal décalées)",
        standardization="Cast entier sécurisé (valeurs non numériques -> NULL)",
        governance_tag="Obligations Légales",
    ),
    MetaField(
        source_column="Mortgages.NumMortCharges / Outstanding",
        silver_column="num_mort_charges / num_mort_outstanding",
        gold_table="fact_company_filings",
        gold_column="num_mort_charges, num_mort_outstanding, num_mort_satisfied",
        data_type="INTEGER",
        required=False,
        validation_rule="Entier >= 0 (défaut 0)",
        standardization="Cast entier sécurisé",
        governance_tag="Risque Crédit / Hypothèques",
    ),
    MetaField(
        source_column="SICCode.SicText_1..4",
        silver_column="sics (nested -> unpivot)",
        gold_table="dim_sic_codes",
        gold_column="sic_rank, sic_code, sic_description",
        data_type="RELATION 1:N",
        required=False,
        validation_rule="Découpage regex ^(\\d{4,5})\\s*-\\s*(.+)$",
        standardization="Unpivot normalisé (1..4 lignes par entreprise)",
        governance_tag="Segmentation Sectorielle",
    ),
    MetaField(
        source_column="PreviousName_1..10.{CONDATE,CompanyName}",
        silver_column="previous_names (nested -> unpivot)",
        gold_table="dim_previous_names",
        gold_column="change_rank, change_date, previous_company_name",
        data_type="RELATION 1:N",
        required=False,
        validation_rule="Date ISO optionnelle + ancien nom non vide",
        standardization="Unpivot normalisé (traçabilité jusqu'à 10 renommages KYC)",
        governance_tag="Historique & Traçabilité KYC",
    ),
]


LINEAGE_STAGES = [
    {
        "stage": "1. Bronze (Ingestion)",
        "tools": "CSV brut / Apache Kafka (topic companies.events)",
        "input": "Flux brut UK Companies House (55 colonnes)",
        "output": "Couche Bronze immuable (Parquet / événements JSON)",
        "controls": "Scan de schéma, comptage des lignes ingérées, horodatage de lot",
    },
    {
        "stage": "2. Silver (Nettoyage & Quarantaine)",
        "tools": "PySpark / Pipeline Service",
        "input": "Enregistrements Bronze bruts",
        "output": "Silver validé + table quarantine_rejects",
        "controls": "Validation regex PK, référentiel statuts, dates ISO, déduplication",
    },
    {
        "stage": "3. Data Quality Gate",
        "tools": "DQ Gate automatisé (seuil >= 95 %)",
        "input": "Métriques Silver vs Quarantaine",
        "output": "Statut PASSED / FAILED + rapport JSON horodaté",
        "controls": "Unicité clé primaire, taux de validité minimal, non-vacuité",
    },
    {
        "stage": "4. Gold (Modèle en Étoile)",
        "tools": "SparkSQL / MySQL 8 / SQLite (démo)",
        "input": "Silver validé + unpivot SIC & PreviousNames",
        "output": "5 tables en étoile (1 fait + 4 dimensions)",
        "controls": "Intégrité référentielle (company_number), idempotence UPSERT",
    },
    {
        "stage": "5. Pilotage & Reporting KYC",
        "tools": "Apache Airflow · FastAPI · Cockpit Streamlit / Power BI",
        "input": "Couche Gold + Data Catalogue + table batch_runs",
        "output": "KPIs KYC, suivi des lots, recherche d'entités, audit des rejets",
        "controls": "Traçabilité par batch_id, latence (ms) et débit (lignes/s)",
    },
]


REQUIRED_SOURCE_COLUMNS = {
    "CompanyName",
    "CompanyNumber",
    "CompanyCategory",
    "CompanyStatus",
    "CountryOfOrigin",
    "IncorporationDate",
    "RegAddress.PostTown",
    "RegAddress.PostCode",
    "SICCode.SicText_1",
}


def scan_source_schema(csv_path: Path) -> dict:
    """Effectue un scan / pré-check du fichier source avant ingestion."""
    if not csv_path.exists():
        return {
            "source_path": str(csv_path),
            "exists": False,
            "status": "MISSING",
            "column_count": 0,
            "row_count": 0,
            "missing_required_columns": sorted(REQUIRED_SOURCE_COLUMNS),
        }

    with csv_path.open("r", encoding="utf-8") as f:
        reader = csv.reader(f)
        header = next(reader, [])
        row_count = sum(1 for _ in reader)

    header_set = set(header)
    missing = sorted(REQUIRED_SOURCE_COLUMNS - header_set)
    return {
        "source_path": str(csv_path.name),
        "exists": True,
        "status": "VALID_CONTRACT" if not missing else "SCHEMA_DRIFT",
        "column_count": len(header),
        "row_count": row_count,
        "missing_required_columns": missing,
        "detected_nested_groups": {
            "sic_codes_columns": sum(1 for c in header if c.startswith("SICCode.SicText_")),
            "previous_name_columns": sum(1 for c in header if c.startswith("PreviousName_")),
            "mortgage_columns": sum(1 for c in header if c.startswith("Mortgages.")),
        },
    }


def get_catalog_payload(csv_path: Path | None = None) -> dict:
    """Retourne le catalogue complet (métadonnées, lignage et pré-check source)."""
    payload = {
        "catalog_name": "Companies House Lakehouse Data Catalogue",
        "version": "2.0",
        "field_count": len(CATALOG_FIELDS),
        "fields": [asdict(f) for f in CATALOG_FIELDS],
        "lineage": LINEAGE_STAGES,
    }
    if csv_path is not None:
        payload["source_precheck"] = scan_source_schema(csv_path)
    return payload
