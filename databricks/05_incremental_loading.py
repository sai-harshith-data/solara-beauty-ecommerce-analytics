# Databricks notebook source
from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# COMMAND ----------

spark.sql("""
DROP TABLE IF EXISTS bronze.orders_incremental_demo
""")

spark.sql("""
DROP TABLE IF EXISTS bronze.orders_source_changes_demo
""")

spark.sql("""
CREATE SCHEMA IF NOT EXISTS ops
""")

spark.sql("""
CREATE TABLE IF NOT EXISTS ops.pipeline_watermarks (
    pipeline_name STRING,
    last_watermark TIMESTAMP
)
USING DELTA
""")

# COMMAND ----------

spark.sql("""
DELETE FROM ops.pipeline_watermarks
WHERE pipeline_name = 'orders_incremental_demo'
""")

# COMMAND ----------

spark.sql("""
INSERT INTO ops.pipeline_watermarks
VALUES (
    'orders_incremental_demo',
    TIMESTAMP('1900-01-01 00:00:00')
)
""")

# COMMAND ----------

display(
    spark.table("ops.pipeline_watermarks")
)

# COMMAND ----------

orders_original = spark.table("bronze.orders")

# COMMAND ----------

(
    orders_original
    .write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("bronze.orders_incremental_demo")
)

# COMMAND ----------

original_count = orders_original.count()

demo_count = (
    spark.table("bronze.orders_incremental_demo")
    .count()
)

print("Original orders:", original_count)
print("Demo orders:", demo_count)

# COMMAND ----------

existing_order = (
    spark.table("bronze.orders")
    .orderBy("order_id")
    .limit(1)
)

# COMMAND ----------

display(existing_order)

# COMMAND ----------

existing_order_id = (
    existing_order
    .select("order_id")
    .first()["order_id"]
)

print("Existing order:", existing_order_id)

# COMMAND ----------

new_order_id = "O_INCREMENTAL_DEMO_001"

# COMMAND ----------

existing_new_id_count = (
    spark.table("bronze.orders")
    .filter(
        F.col("order_id") == new_order_id
    )
    .count()
)

print(
    "Existing rows with demo ID:",
    existing_new_id_count
)

# COMMAND ----------

existing_old_version = (
    existing_order
    .withColumn(
        "order_status",
        F.lit("Completed")
    )
    .withColumn(
        "source_updated_at",
        F.expr(
            "current_timestamp() - INTERVAL 10 MINUTES"
        )
    )
)

# COMMAND ----------

existing_latest_version = (
    existing_order
    .withColumn(
        "order_status",
        F.lit("Refunded")
    )
    .withColumn(
        "source_updated_at",
        F.current_timestamp()
    )
)

# COMMAND ----------

new_order = (
    existing_order
    .withColumn(
        "order_id",
        F.lit(new_order_id)
    )
    .withColumn(
        "order_status",
        F.lit("Completed")
    )
    .withColumn(
        "source_updated_at",
        F.current_timestamp()
    )
)

# COMMAND ----------

source_changes = (
    existing_old_version
    .unionByName(existing_latest_version)
    .unionByName(new_order)
)

# COMMAND ----------

display(
    source_changes.select(
        "order_id",
        "order_status",
        "source_updated_at"
    )
)

# COMMAND ----------

(
    source_changes
    .write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(
        "bronze.orders_source_changes_demo"
    )
)

# COMMAND ----------

display(
    spark.table(
        "bronze.orders_source_changes_demo"
    )
    .groupBy("order_id")
    .count()
    .filter(
        F.col("count") > 1
    )
)

# COMMAND ----------

last_watermark = (
    spark.table("ops.pipeline_watermarks")
    .filter(
        F.col("pipeline_name")
        == "orders_incremental_demo"
    )
    .select("last_watermark")
    .first()["last_watermark"]
)

print(
    "Last watermark:",
    last_watermark
)

# COMMAND ----------

incremental_source = (
    spark.table(
        "bronze.orders_source_changes_demo"
    )
    .filter(
        F.col("source_updated_at")
        > F.lit(last_watermark)
    )
)

# COMMAND ----------

print(
    "Incremental rows:",
    incremental_source.count()
)

display(
    incremental_source.select(
        "order_id",
        "order_status",
        "source_updated_at"
    )
)

# COMMAND ----------

dedupe_window = (
    Window
    .partitionBy("order_id")
    .orderBy(
        F.col("source_updated_at").desc()
    )
)

# COMMAND ----------

incremental_source_ranked = (
    incremental_source
    .withColumn(
        "row_num",
        F.row_number().over(dedupe_window)
    )
)

# COMMAND ----------

display(
    incremental_source_ranked.select(
        "order_id",
        "order_status",
        "source_updated_at",
        "row_num"
    )
)

# COMMAND ----------

incremental_source_deduped = (
    incremental_source_ranked
    .filter(
        F.col("row_num") == 1
    )
    .drop("row_num")
)

# COMMAND ----------

display(
    incremental_source_deduped.select(
        "order_id",
        "order_status",
        "source_updated_at"
    )
)

# COMMAND ----------

duplicates_after_dedupe = (
    incremental_source_deduped
    .groupBy("order_id")
    .count()
    .filter(
        F.col("count") > 1
    )
    .count()
)

print(
    "Duplicate order IDs after dedupe:",
    duplicates_after_dedupe
)

# COMMAND ----------

print(
    "Rows:",
    incremental_source_deduped.count()
)

print(
    "Distinct order IDs:",
    incremental_source_deduped
    .select("order_id")
    .distinct()
    .count()
)

# COMMAND ----------

merge_batch = (
    incremental_source_deduped
    .drop("source_updated_at")
)

# COMMAND ----------

display(
    merge_batch
)

# COMMAND ----------

before_count = (
    spark.table(
        "bronze.orders_incremental_demo"
    )
    .count()
)

print(
    "Rows before MERGE:",
    before_count
)

# COMMAND ----------

target = DeltaTable.forName(
    spark,
    "bronze.orders_incremental_demo"
)

# COMMAND ----------

(
    target.alias("target")
    .merge(
        merge_batch.alias("source"),
        "target.order_id = source.order_id"
    )
    .whenMatchedUpdateAll()
    .whenNotMatchedInsertAll()
    .execute()
)

# COMMAND ----------

after_count = (
    spark.table(
        "bronze.orders_incremental_demo"
    )
    .count()
)

print("Before:", before_count)
print("After:", after_count)
print("Difference:", after_count - before_count)

# COMMAND ----------

display(
    spark.table(
        "bronze.orders_incremental_demo"
    )
    .filter(
        F.col("order_id")
        == existing_order_id
    )
    .select(
        "order_id",
        "order_status",
        "_ingested_at"
    )
)

# COMMAND ----------

display(
    spark.table(
        "bronze.orders_incremental_demo"
    )
    .filter(
        F.col("order_id")
        == new_order_id
    )
)

# COMMAND ----------

new_order_count = (
    spark.table(
        "bronze.orders_incremental_demo"
    )
    .filter(
        F.col("order_id")
        == new_order_id
    )
    .count()
)

print(
    "New order rows:",
    new_order_count
)

# COMMAND ----------

new_watermark = (
    incremental_source_deduped
    .agg(
        F.max(
            "source_updated_at"
        ).alias("new_watermark")
    )
    .first()["new_watermark"]
)

print(
    "New watermark:",
    new_watermark
)

# COMMAND ----------

watermark_update = spark.createDataFrame(
    [
        (
            "orders_incremental_demo",
            new_watermark
        )
    ],
    [
        "pipeline_name",
        "last_watermark"
    ]
)

# COMMAND ----------

watermark_target = DeltaTable.forName(
    spark,
    "ops.pipeline_watermarks"
)

# COMMAND ----------

(
    watermark_target.alias("target")
    .merge(
        watermark_update.alias("source"),
        "target.pipeline_name = source.pipeline_name"
    )
    .whenMatchedUpdate(
        set={
            "last_watermark":
            "source.last_watermark"
        }
    )
    .whenNotMatchedInsertAll()
    .execute()
)

# COMMAND ----------

display(
    spark.table(
        "ops.pipeline_watermarks"
    )
)

# COMMAND ----------

last_watermark = (
    spark.table(
        "ops.pipeline_watermarks"
    )
    .filter(
        F.col("pipeline_name")
        == "orders_incremental_demo"
    )
    .select("last_watermark")
    .first()["last_watermark"]
)

print(
    "Current watermark:",
    last_watermark
)

# COMMAND ----------

second_run_source = (
    spark.table(
        "bronze.orders_source_changes_demo"
    )
    .filter(
        F.col("source_updated_at")
        > F.lit(last_watermark)
    )
)

# COMMAND ----------

print(
    "Rows to process on second run:",
    second_run_source.count()
)