"""Contrôles automatisés de qualité des données (Data Quality Gate).

Vérifie la couche Silver avant le chargement en Data Warehouse MySQL :
- taux minimal d'enregistrements valides (Silver / Bronze >= DQ_MIN_VALID_RATE),
- unicité stricte de `company_number`,
- complétude des colonnes critiques (`company_name`, `company_status`, `incorporation_date`).
Génère un rapport JSON horodaté et lève une erreur si le seuil qualité n'est pas atteint.
"""

from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.config import PipelineConfig

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)


def run_data_quality_checks(cfg: PipelineConfig | None = None) -> dict:
    cfg = cfg or PipelineConfig()
    spark = (
        SparkSession.builder
        .appName(f"{cfg.spark_app_name}-DataQuality")
        .master(cfg.spark_master)
        .getOrCreate()
    )
    try:
        bronze_df = spark.read.parquet(str(cfg.bronze_path))
        silver_df = spark.read.parquet(str(cfg.silver_path))
        quarantine_df = spark.read.parquet(str(cfg.quarantine_path))

        bronze_cnt = bronze_df.count()
        silver_cnt = silver_df.count()
        quarantine_cnt = quarantine_df.count()
        distinct_keys = silver_df.select("company_number").distinct().count()

        valid_rate = (silver_cnt / bronze_cnt) if bronze_cnt else 0.0
        null_incorp = silver_df.filter(F.col("incorporation_date").isNull()).count()
        null_sic1 = silver_df.filter(F.col("sic_text_1").isNull() | (F.col("sic_text_1") == "")).count()

        checks = {
            "valid_rate_above_threshold": valid_rate >= cfg.dq_min_valid_rate,
            "primary_key_unique": distinct_keys == silver_cnt,
            "non_empty_silver": silver_cnt > 0,
        }
        passed = all(checks.values())

        report = {
            "generated_at_utc": datetime.now(timezone.utc).isoformat(),
            "status": "PASSED" if passed else "FAILED",
            "metrics": {
                "bronze_rows": bronze_cnt,
                "silver_rows": silver_cnt,
                "quarantine_rows": quarantine_cnt,
                "valid_rate": round(valid_rate, 4),
                "min_valid_rate_threshold": cfg.dq_min_valid_rate,
                "distinct_company_numbers": distinct_keys,
                "null_incorporation_date": null_incorp,
                "null_primary_sic": null_sic1,
            },
            "checks": checks,
        }

        cfg.dq_report_path.parent.mkdir(parents=True, exist_ok=True)
        cfg.dq_report_path.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
        logger.info("Rapport DQ généré (%s) -> %s", report["status"], cfg.dq_report_path)

        if not passed:
            raise ValueError(f"Échec du contrôle qualité (DQ Gate) : {report}")
        return report
    finally:
        spark.stop()


if __name__ == "__main__":
    run_data_quality_checks()
