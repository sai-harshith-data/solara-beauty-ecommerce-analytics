# Databricks notebook source
from pyspark.sql import functions as F


# COMMAND ----------

catalog_name = spark.sql(
    "SELECT current_catalog()"
).first()[0]

print(catalog_name)

# COMMAND ----------

def ingest_csv_to_bronze(file_name, table_name):

    file_path = (
        f"/Volumes/{catalog_name}/bronze/raw_files/{file_name}"
    )

    raw_df = (
        spark.read
        .option("header", True)
        .csv(file_path)
    )

    bronze_df = (
        raw_df
        .withColumn(
            "_ingested_at",
            F.current_timestamp()
        )
        .withColumn(
            "_source_file",
            F.col("_metadata.file_path")
        )
    )

    (
        bronze_df.write
        .format("delta")
        .mode("overwrite")
        .saveAsTable(
            f"bronze.{table_name}"
        )
    )

    print(
        f"bronze.{table_name}: "
        f"{bronze_df.count()} rows"
    )

# COMMAND ----------

source_tables = {
    "products.csv": "products",
    "customers.csv": "customers",
    "orders.csv": "orders",
    "order_items.csv": "order_items",
    "inventory_snapshot.csv": "inventory_snapshot",
    "marketing_campaigns.csv": "marketing_campaigns",
    "web_sessions.csv": "web_sessions",
    "returns.csv": "returns"
}

# COMMAND ----------

for file_name, table_name in source_tables.items():

    ingest_csv_to_bronze(
        file_name,
        table_name
    )