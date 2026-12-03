"""Couche Silver -> Gold (Modèle en Étoile SparkSQL + chargement JDBC natif MySQL).

Améliorations par rapport à une approche naïve `.toPandas().to_sql()` :
- Construction distribuée des 5 tables du modèle en étoile en SparkSQL.
- Dénormalisation (unpivot) des 4 codes SIC (`SICCode.SicText_1..4`) et des
  10 dénominations historiques (`PreviousName_1..10`) en tables relationnelles propres.
- Écriture distribuée par lots via le connecteur JDBC Spark natif (`batchsize=5000`).
"""

from __future__ import annotations

import logging
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.config import PipelineConfig

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)


def build_star_schema_tables(silver_df: DataFrame) -> dict[str, DataFrame]:
    """Construit les 4 dimensions et la table de faits du modèle en étoile."""
    dim_company = silver_df.select(
        "company_number",
        "company_name",
        "company_category",
        "company_status",
        "country_of_origin",
        "account_category",
        "company_uri",
    )

    dim_address = silver_df.select(
        "company_number",
        "care_of",
        "po_box",
        "address_line_1",
        "address_line_2",
        "post_town",
        "county",
        "country",
        "post_code",
    )

    # Unpivot des 4 codes SIC avec extraction du code numérique (ex. "99999 - Dormant Company")
    sic_stack = ", ".join(f"{i}, sic_text_{i}" for i in range(1, 5))
    dim_sic_codes = (
        silver_df.select(
            "company_number",
            F.expr(f"stack(4, {sic_stack}) as (sic_rank, sic_raw)"),
        )
        .filter(F.col("sic_raw").isNotNull() & (F.length(F.trim(F.col("sic_raw"))) > 0))
        .select(
            "company_number",
            "sic_rank",
            F.regexp_extract(F.col("sic_raw"), r"^(\d{4,5})\s*-\s*", 1).alias("sic_code"),
            F.trim(F.regexp_replace(F.col("sic_raw"), r"^\d{4,5}\s*-\s*", "")).alias("sic_description"),
        )
    )

    # Unpivot des 10 anciens noms d'entreprise (PreviousName_1..10)
    prev_stack = ", ".join(f"{i}, prev_date_{i}, prev_name_{i}" for i in range(1, 11))
    dim_previous_names = (
        silver_df.select(
            "company_number",
            F.expr(f"stack(10, {prev_stack}) as (change_rank, change_date, previous_company_name)"),
        )
        .filter(F.col("previous_company_name").isNotNull() & (F.length(F.trim(F.col("previous_company_name"))) > 0))
    )

    fact_company_filings = silver_df.select(
        "company_number",
        "incorporation_date",
        "dissolution_date",
        "accounts_ref_day",
        "accounts_ref_month",
        "accounts_next_due_date",
        "accounts_last_made_up",
        "returns_next_due_date",
        "returns_last_made_up",
        "conf_stmt_next_due_date",
        "conf_stmt_last_made_up",
        "num_mort_charges",
        "num_mort_outstanding",
        "num_mort_part_satisfied",
        "num_mort_satisfied",
        "num_gen_partners",
        "num_lim_partners",
    )

    return {
        "dim_company": dim_company,
        "dim_address": dim_address,
        "dim_sic_codes": dim_sic_codes,
        "dim_previous_names": dim_previous_names,
        "fact_company_filings": fact_company_filings,
    }


def write_to_mysql_jdbc(df: DataFrame, table_name: str, cfg: PipelineConfig, mode: str = "overwrite") -> None:
    """Écrit un DataFrame Spark dans MySQL via JDBC distribué."""
    (
        df.write
        .format("jdbc")
        .option("url", cfg.mysql_jdbc_url)
        .option("driver", "com.mysql.cj.jdbc.Driver")
        .option("dbtable", table_name)
        .option("user", cfg.mysql_user)
        .option("password", cfg.mysql_password)
        .option("batchsize", "5000")
        .option("truncate", "true")
        .mode(mode)
        .save()
    )
    logger.info("Table MySQL '%s' chargée avec succès.", table_name)


def run_silver_to_gold(cfg: PipelineConfig | None = None, load_mysql: bool = True) -> dict[str, int]:
    cfg = cfg or PipelineConfig()
    builder = (
        SparkSession.builder
        .appName(f"{cfg.spark_app_name}-SilverToGold")
        .master(cfg.spark_master)
    )
    if load_mysql:
        builder = builder.config("spark.jars.packages", cfg.spark_jdbc_package)

    spark = builder.getOrCreate()
    try:
        silver_df = spark.read.parquet(str(cfg.silver_path))
        tables = build_star_schema_tables(silver_df)

        counts: dict[str, int] = {}
        # Ordre respectant les clés étrangères : dim_company en premier
        ordered_names = [
            "dim_company",
            "dim_address",
            "dim_sic_codes",
            "dim_previous_names",
            "fact_company_filings",
        ]
        for table_name in ordered_names:
            df_table = tables[table_name]
            counts[table_name] = df_table.count()
            df_table.write.mode("overwrite").parquet(str(cfg.gold_path / table_name))
            if load_mysql:
                if not cfg.mysql_password:
                    raise RuntimeError("MYSQL_PASSWORD non défini dans l'environnement (.env).")
                write_to_mysql_jdbc(df_table, table_name, cfg)

        logger.info("Chargement Gold terminé : %s", counts)
        return counts
    finally:
        spark.stop()


if __name__ == "__main__":
    run_silver_to_gold()
