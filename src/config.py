"""Configuration centralisée du pipeline via variables d'environnement."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass

PROJECT_ROOT = Path(__file__).resolve().parent.parent


def _resolve_path(env_var: str, default_rel: str) -> Path:
    raw = os.getenv(env_var, default_rel)
    p = Path(raw)
    return p if p.is_absolute() else PROJECT_ROOT / p


@dataclass(frozen=True)
class PipelineConfig:
    # Chemins Medallion
    input_csv_path: Path = _resolve_path("INPUT_CSV_PATH", "data/sample/companies_house_sample.csv")
    bronze_path: Path = _resolve_path("BRONZE_PATH", "data/bronze/companies_raw")
    silver_path: Path = _resolve_path("SILVER_PATH", "data/silver/companies_clean")
    quarantine_path: Path = _resolve_path("QUARANTINE_PATH", "data/quarantine/companies_rejected")
    gold_path: Path = _resolve_path("GOLD_PATH", "data/gold/star_schema")
    dq_report_path: Path = _resolve_path("DQ_REPORT_PATH", "data/reports/data_quality_report.json")

    # Spark
    spark_app_name: str = os.getenv("SPARK_APP_NAME", "CompaniesHouseBigDataPipeline")
    spark_master: str = os.getenv("SPARK_MASTER", "local[*]")
    spark_jdbc_package: str = os.getenv("SPARK_JDBC_DRIVER_PACKAGE", "com.mysql:mysql-connector-j:8.3.0")

    # MySQL
    mysql_host: str = os.getenv("MYSQL_HOST", "localhost")
    mysql_port: int = int(os.getenv("MYSQL_PORT", "3306"))
    mysql_database: str = os.getenv("MYSQL_DATABASE", "companies_dw")
    mysql_user: str = os.getenv("MYSQL_USER", "etl_user")
    mysql_password: str = os.getenv("MYSQL_PASSWORD", "")

    # Kafka
    kafka_bootstrap_servers: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    kafka_topic: str = os.getenv("KAFKA_TOPIC", "companies.events")
    kafka_consumer_group: str = os.getenv("KAFKA_CONSUMER_GROUP", "companies-spark-consumer")
    stream_checkpoint_dir: Path = _resolve_path("STREAM_CHECKPOINT_DIR", "data/checkpoints/companies_stream")

    # Data Quality
    dq_min_valid_rate: float = float(os.getenv("DQ_MIN_VALID_RATE", "0.95"))

    @property
    def mysql_jdbc_url(self) -> str:
        return (
            f"jdbc:mysql://{self.mysql_host}:{self.mysql_port}/{self.mysql_database}"
            "?rewriteBatchedStatements=true&useSSL=false&allowPublicKeyRetrieval=true"
        )
