"""Couches Bronze -> Silver (PySpark) avec détection d'anomalies et quarantaine.

Étapes exécutées :
1. Ingestion du CSV brut avec schéma strict (couche Bronze).
2. Normalisation des noms de colonnes, nettoyage des chaînes et parsing des dates `dd/MM/yyyy`.
3. Détection des lignes corrompues ou décalées (numéro d'entreprise invalide, statut inconnu)
   et routage vers la zone de quarantaine (`QUARANTINE_PATH`).
4. Déduplication sur `company_number` et écriture en Parquet partitionné par `company_status`.
"""

from __future__ import annotations

import logging
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType

from src.config import PipelineConfig
from src.schemas import (
    COMPANY_NUMBER_REGEX,
    DATE_FORMAT_SPARK,
    VALID_COMPANY_STATUSES,
    get_raw_spark_schema,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)


def build_spark_session(cfg: PipelineConfig) -> SparkSession:
    return (
        SparkSession.builder
        .appName(f"{cfg.spark_app_name}-BronzeToSilver")
        .master(cfg.spark_master)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
        .getOrCreate()
    )


def clean_and_split_records(raw_df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Nettoie les colonnes brutes et sépare les lignes valides (Silver) des rejets (Quarantine)."""
    df = raw_df.select(
        F.trim(F.regexp_replace(F.col("CompanyName"), r'^"+|"+$', "")).alias("company_name"),
        F.upper(F.trim(F.col("CompanyNumber"))).alias("company_number"),
        F.trim(F.col("`RegAddress.CareOf`")).alias("care_of"),
        F.trim(F.col("`RegAddress.POBox`")).alias("po_box"),
        F.trim(F.col("`RegAddress.AddressLine1`")).alias("address_line_1"),
        F.trim(F.col("`RegAddress.AddressLine2`")).alias("address_line_2"),
        F.upper(F.trim(F.col("`RegAddress.PostTown`"))).alias("post_town"),
        F.upper(F.trim(F.col("`RegAddress.County`"))).alias("county"),
        F.upper(F.trim(F.col("`RegAddress.Country`"))).alias("country"),
        F.upper(F.trim(F.col("`RegAddress.PostCode`"))).alias("post_code"),
        F.trim(F.col("CompanyCategory")).alias("company_category"),
        F.trim(F.col("CompanyStatus")).alias("company_status"),
        F.trim(F.col("CountryOfOrigin")).alias("country_of_origin"),
        F.to_date(F.trim(F.col("DissolutionDate")), DATE_FORMAT_SPARK).alias("dissolution_date"),
        F.to_date(F.trim(F.col("IncorporationDate")), DATE_FORMAT_SPARK).alias("incorporation_date"),
        F.col("`Accounts.AccountRefDay`").cast(IntegerType()).alias("accounts_ref_day"),
        F.col("`Accounts.AccountRefMonth`").cast(IntegerType()).alias("accounts_ref_month"),
        F.to_date(F.trim(F.col("`Accounts.NextDueDate`")), DATE_FORMAT_SPARK).alias("accounts_next_due_date"),
        F.to_date(F.trim(F.col("`Accounts.LastMadeUpDate`")), DATE_FORMAT_SPARK).alias("accounts_last_made_up"),
        F.trim(F.col("`Accounts.AccountCategory`")).alias("account_category"),
        F.to_date(F.trim(F.col("`Returns.NextDueDate`")), DATE_FORMAT_SPARK).alias("returns_next_due_date"),
        F.to_date(F.trim(F.col("`Returns.LastMadeUpDate`")), DATE_FORMAT_SPARK).alias("returns_last_made_up"),
        F.coalesce(F.col("`Mortgages.NumMortCharges`").cast(IntegerType()), F.lit(0)).alias("num_mort_charges"),
        F.coalesce(F.col("`Mortgages.NumMortOutstanding`").cast(IntegerType()), F.lit(0)).alias("num_mort_outstanding"),
        F.coalesce(F.col("`Mortgages.NumMortPartSatisfied`").cast(IntegerType()), F.lit(0)).alias("num_mort_part_satisfied"),
        F.coalesce(F.col("`Mortgages.NumMortSatisfied`").cast(IntegerType()), F.lit(0)).alias("num_mort_satisfied"),
        F.trim(F.col("`SICCode.SicText_1`")).alias("sic_text_1"),
        F.trim(F.col("`SICCode.SicText_2`")).alias("sic_text_2"),
        F.trim(F.col("`SICCode.SicText_3`")).alias("sic_text_3"),
        F.trim(F.col("`SICCode.SicText_4`")).alias("sic_text_4"),
        F.coalesce(F.col("`LimitedPartnerships.NumGenPartners`").cast(IntegerType()), F.lit(0)).alias("num_gen_partners"),
        F.coalesce(F.col("`LimitedPartnerships.NumLimPartners`").cast(IntegerType()), F.lit(0)).alias("num_lim_partners"),
        F.trim(F.col("URI")).alias("company_uri"),
        *[
            expr
            for idx in range(1, 11)
            for expr in (
                F.to_date(F.trim(F.col(f"`PreviousName_{idx}.CONDATE`")), DATE_FORMAT_SPARK).alias(f"prev_date_{idx}"),
                F.trim(F.regexp_replace(F.col(f"`PreviousName_{idx}.CompanyName`"), r'^"+|"+$', "")).alias(f"prev_name_{idx}"),
            )
        ],
        F.to_date(F.trim(F.col("ConfStmtNextDueDate")), DATE_FORMAT_SPARK).alias("conf_stmt_next_due_date"),
        F.to_date(F.trim(F.col("ConfStmtLastMadeUpDate")), DATE_FORMAT_SPARK).alias("conf_stmt_last_made_up"),
    )

    valid_condition = (
        F.col("company_number").isNotNull()
        & F.col("company_number").rlike(COMPANY_NUMBER_REGEX)
        & F.col("company_name").isNotNull()
        & (F.length(F.col("company_name")) > 0)
        & F.col("company_status").isin(list(VALID_COMPANY_STATUSES))
    )

    silver_df = df.filter(valid_condition).dropDuplicates(["company_number"])
    quarantine_df = (
        df.filter(~valid_condition)
        .withColumn(
            "rejection_reason",
            F.when(~F.col("company_number").rlike(COMPANY_NUMBER_REGEX), F.lit("INVALID_COMPANY_NUMBER"))
            .when(~F.col("company_status").isin(list(VALID_COMPANY_STATUSES)), F.lit("INVALID_COMPANY_STATUS"))
            .otherwise(F.lit("MISSING_REQUIRED_FIELD")),
        )
        .withColumn("rejected_at", F.current_timestamp())
    )
    return silver_df, quarantine_df


def run_bronze_to_silver(cfg: PipelineConfig | None = None) -> dict[str, int]:
    cfg = cfg or PipelineConfig()
    spark = build_spark_session(cfg)
    try:
        logger.info("Lecture CSV brut (Bronze) : %s", cfg.input_csv_path)
        raw_df = (
            spark.read
            .option("header", "true")
            .option("quote", '"')
            .option("escape", '"')
            .schema(get_raw_spark_schema())
            .csv(str(cfg.input_csv_path))
        )

        # Persistance Bronze brute en Parquet
        raw_df.write.mode("overwrite").parquet(str(cfg.bronze_path))
        bronze_count = raw_df.count()

        silver_df, quarantine_df = clean_and_split_records(raw_df)
        silver_count = silver_df.count()
        quarantine_count = quarantine_df.count()

        logger.info("Silver : %d lignes valides | Quarantine : %d lignes rejetées", silver_count, quarantine_count)

        silver_df.write.mode("overwrite").partitionBy("company_status").parquet(str(cfg.silver_path))
        quarantine_df.write.mode("overwrite").parquet(str(cfg.quarantine_path))

        return {
            "bronze_count": bronze_count,
            "silver_count": silver_count,
            "quarantine_count": quarantine_count,
        }
    finally:
        spark.stop()


if __name__ == "__main__":
    run_bronze_to_silver()
