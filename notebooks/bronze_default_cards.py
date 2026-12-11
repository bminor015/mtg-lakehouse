# Databricks notebook source
from pyspark.sql import functions as F

RAW_PATH = "/Volumes/workspace/mtg/raw/default_cards/"

df = (
    spark.read
    .option("pathGlobFilter", "*.jsonl.gz")
    .text(RAW_PATH)
)

df.printSchema()

df.select("_metadata.file_path").distinct().orderBy("file_path").show(truncate=False)

df.groupBy("ingest_date").count().orderBy("ingest_date").show()

df.select(F.substring("value", 1, 120).alias("value_head")).show(2, truncate=False)

# COMMAND ----------

TARGET = "workspace.mtg.bronze_default_cards"

bronze = df.select(
    F.col("value"),
    F.col("ingest_date"),
    F.col("_metadata.file_path").alias("source_file"),
    F.regexp_extract(
        F.col("_metadata.file_path"),
        r"default-cards-(\d{14})\.jsonl\.gz$",
        1,
    ).alias("source_version"),
    F.current_timestamp().alias("loaded_at"),
)

(
    bronze.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(TARGET)
)

# COMMAND ----------

spark.sql(f"""
    SELECT
        ingest_date,
        source_version,
        count(*)                        AS row_count,
        count(DISTINCT source_file)     AS files,
        min(loaded_at) = max(loaded_at) AS single_load
    FROM {TARGET}
    GROUP BY ALL
    ORDER BY ingest_date
""").show(truncate=False)

# COMMAND ----------

spark.sql(f"DESCRIBE HISTORY {TARGET}").select("version", "timestamp", "operation", "operationMetrics.numOutputRows").show(truncate=False)