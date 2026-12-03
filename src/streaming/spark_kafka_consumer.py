"""Consommateur PySpark Structured Streaming connecté à Apache Kafka.

Lit le flux JSON du topic `companies.events`, valide le schéma, agrège en temps réel
le nombre d'entreprises par statut et pays d'origine, et gère le checkpointing.
"""

from __future__ import annotations

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from src.config import PipelineConfig

EVENT_SCHEMA = StructType([
    StructField("event_timestamp", StringType(), True),
    StructField("company_number", StringType(), True),
    StructField("company_name", StringType(), True),
    StructField("company_status", StringType(), True),
    StructField("company_category", StringType(), True),
    StructField("country_of_origin", StringType(), True),
    StructField("incorporation_date", StringType(), True),
    StructField("primary_sic", StringType(), True),
    StructField("post_town", StringType(), True),
])


def run_streaming_consumer(cfg: PipelineConfig | None = None) -> None:
    cfg = cfg or PipelineConfig()
    spark = (
        SparkSession.builder
        .appName(f"{cfg.spark_app_name}-KafkaStreaming")
        .master(cfg.spark_master)
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    raw_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", cfg.kafka_bootstrap_servers)
        .option("subscribe", cfg.kafka_topic)
        .option("startingOffsets", "earliest")
        .load()
    )

    parsed_stream = (
        raw_stream
        .select(F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("event"))
        .select("event.*")
        .filter(F.col("company_number").isNotNull())
    )

    agg_stream = (
        parsed_stream
        .groupBy("company_status", "country_of_origin")
        .agg(F.count("*").alias("event_count"))
    )

    query = (
        agg_stream.writeStream
        .outputMode("complete")
        .format("console")
        .option("truncate", "false")
        .option("checkpointLocation", str(cfg.stream_checkpoint_dir))
        .start()
    )
    query.awaitTermination()


if __name__ == "__main__":
    run_streaming_consumer()
