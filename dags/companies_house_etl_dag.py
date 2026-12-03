"""DAG Apache Airflow 2.x orchestrant le pipeline Medallion Companies House.

Chaîne d'exécution :
    validate_source_file >> bronze_to_silver >> data_quality_gate >> silver_to_gold_mysql
"""

from __future__ import annotations

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

from src.config import PipelineConfig
from src.etl.bronze_to_silver import run_bronze_to_silver
from src.etl.data_quality import run_data_quality_checks
from src.etl.silver_to_gold_mysql import run_silver_to_gold


def validate_source_file() -> str:
    cfg = PipelineConfig()
    if not cfg.input_csv_path.exists():
        raise FileNotFoundError(f"Fichier source introuvable : {cfg.input_csv_path}")
    size_bytes = cfg.input_csv_path.stat().st_size
    if size_bytes == 0:
        raise ValueError(f"Fichier source vide : {cfg.input_csv_path}")
    return f"Source valide : {cfg.input_csv_path} ({size_bytes} octets)"


default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=3),
}

with DAG(
    dag_id="companies_house_medallion_etl",
    default_args=default_args,
    description="Pipeline ETL Medallion (PySpark -> Data Quality -> Modèle en Étoile MySQL)",
    schedule="@daily",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["pyspark", "mysql", "medallion", "etl", "data-quality"],
) as dag:
    t_validate = PythonOperator(
        task_id="validate_source_file",
        python_callable=validate_source_file,
    )

    t_bronze_to_silver = PythonOperator(
        task_id="bronze_to_silver",
        python_callable=run_bronze_to_silver,
    )

    t_data_quality = PythonOperator(
        task_id="data_quality_gate",
        python_callable=run_data_quality_checks,
    )

    t_silver_to_gold = PythonOperator(
        task_id="silver_to_gold_mysql",
        python_callable=run_silver_to_gold,
    )

    t_validate >> t_bronze_to_silver >> t_data_quality >> t_silver_to_gold
