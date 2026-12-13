# Databricks notebook source
from delta.tables import DeltaTable
from pyspark.sql import functions as F

# COMMAND ----------

catalog_name = spark.sql(
    "SELECT current_catalog()"
).first()[0]

print("Current catalog:", catalog_name)

# COMMAND ----------

spark.sql(f"""
CREATE SCHEMA IF NOT EXISTS `{catalog_name}`.bronze_incremental
""")

# COMMAND ----------

source_tables = {

    "products.csv": {
        "table": "products",
        "keys": ["product_id"]
    },

    "customers.csv": {
        "table": "customers",
        "keys": ["customer_id"]
    },

    "orders.csv": {
        "table": "orders",
        "keys": ["order_id"]
    },

    "order_items.csv": {
        "table": "order_items",
        "keys": ["order_item_id"]
    },

    "inventory_snapshot.csv": {
        "table": "inventory_snapshot",
        "keys": [
            "snapshot_date",
            "product_id",
            "warehouse"
        ]
    },

    "marketing_campaigns.csv": {
        "table": "marketing_campaigns",
        "keys": [
            "date",
            "campaign_id",
            "country"
        ]
    },

    "web_sessions.csv": {
        "table": "web_sessions",
        "keys": ["session_id"]
    },

    "returns.csv": {
        "table": "returns",
        "keys": ["return_id"]
    }
}

# COMMAND ----------

def merge_csv_to_bronze_incremental(
    file_name,
    table_name,
    key_columns
):

    print("\n" + "=" * 60)
    print(f"Processing: {file_name}")
    print("=" * 60)

    # -----------------------------------------
    # Source CSV location
    # -----------------------------------------

    file_path = (
        f"/Volumes/{catalog_name}/bronze/"
        f"raw_files/{file_name}"
    )

    # -----------------------------------------
    # Incremental Bronze target
    # -----------------------------------------

    target_table = (
        f"{catalog_name}."
        f"bronze_incremental."
        f"{table_name}"
    )

    # -----------------------------------------
    # 1. Read source CSV
    # -----------------------------------------

    source_df = (
        spark.read
        .option("header", True)
        .csv(file_path)
        .withColumn(
            "_loaded_at",
            F.current_timestamp()
        )
        .withColumn(
            "_source_file",
            F.col("_metadata.file_path")
        )
    )

    source_count = source_df.count()

    print(
        f"Source rows: {source_count:,}"
    )

    # -----------------------------------------
    # 2. Check NULL business keys
    # -----------------------------------------

    null_condition = None

    for key in key_columns:

        current_condition = (
            F.col(key).isNull()
        )

        if null_condition is None:

            null_condition = current_condition

        else:

            null_condition = (
                null_condition
                | current_condition
            )

    null_key_count = (
        source_df
        .filter(null_condition)
        .count()
    )

    if null_key_count > 0:

        raise Exception(
            f"{table_name}: "
            f"{null_key_count} rows contain "
            f"NULL business keys."
        )

    print(
        "NULL business-key check: PASS"
    )

    # -----------------------------------------
    # 3. Check duplicate business keys
    # -----------------------------------------

    duplicate_keys_df = (
        source_df
        .groupBy(*key_columns)
        .count()
        .filter(
            F.col("count") > 1
        )
    )

    duplicate_key_count = (
        duplicate_keys_df.count()
    )

    if duplicate_key_count > 0:

        print(
            f"{duplicate_key_count} duplicate "
            f"business keys found."
        )

        display(duplicate_keys_df)

        raise Exception(
            f"{table_name}: duplicate business "
            f"keys detected in source."
        )

    print(
        "Duplicate business-key check: PASS"
    )

    # -----------------------------------------
    # 4. First ever load
    # -----------------------------------------

    if not spark.catalog.tableExists(
        target_table
    ):

        (
            source_df.write
            .format("delta")
            .mode("overwrite")
            .saveAsTable(target_table)
        )

        print(
            f"{target_table} created."
        )

        print(
            f"Rows inserted: {source_count:,}"
        )

        return

    # -----------------------------------------
    # 5. Existing target row count
    # -----------------------------------------

    before_count = (
        spark.table(target_table)
        .count()
    )

    print(
        f"Target rows before MERGE: "
        f"{before_count:,}"
    )

    # -----------------------------------------
    # 6. Dynamically build MERGE condition
    # -----------------------------------------

    merge_condition = " AND ".join(
        [
            f"target.`{key}` = source.`{key}`"
            for key in key_columns
        ]
    )

    print(
        "MERGE condition:",
        merge_condition
    )

    # -----------------------------------------
    # 7. Load Delta target
    # -----------------------------------------

    target = DeltaTable.forName(
        spark,
        target_table
    )

    # -----------------------------------------
    # 8. MERGE
    #
    # Existing key -> UPDATE
    # New key      -> INSERT
    # -----------------------------------------

    (
        target.alias("target")
        .merge(
            source_df.alias("source"),
            merge_condition
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

    # -----------------------------------------
    # 9. Row count after MERGE
    # -----------------------------------------

    after_count = (
        spark.table(target_table)
        .count()
    )

    print(
        f"Target rows after MERGE: "
        f"{after_count:,}"
    )

    print(
        f"Net new rows: "
        f"{after_count - before_count:,}"
    )

    print(
        f"{table_name}: MERGE successful"
    )

# COMMAND ----------

for file_name, config in source_tables.items():

    merge_csv_to_bronze_incremental(
        file_name=file_name,
        table_name=config["table"],
        key_columns=config["keys"]
    )

# COMMAND ----------

spark.sql(
    f"SHOW TABLES IN "
    f"`{catalog_name}`.bronze_incremental"
).show(
    truncate=False
)

# COMMAND ----------

incremental_counts = []

for config in source_tables.values():

    table_name = config["table"]

    table_count = (
        spark.table(
            f"{catalog_name}."
            f"bronze_incremental."
            f"{table_name}"
        )
        .count()
    )

    incremental_counts.append(
        (
            table_name,
            table_count
        )
    )

counts_df = spark.createDataFrame(
    incremental_counts,
    [
        "table_name",
        "row_count"
    ]
)

display(counts_df)

# COMMAND ----------

comparison = []

for config in source_tables.values():

    table_name = config["table"]

    full_count = (
        spark.table(
            f"{catalog_name}."
            f"bronze."
            f"{table_name}"
        )
        .count()
    )

    incremental_count = (
        spark.table(
            f"{catalog_name}."
            f"bronze_incremental."
            f"{table_name}"
        )
        .count()
    )

    comparison.append(
        (
            table_name,
            full_count,
            incremental_count,
            full_count == incremental_count
        )
    )

# COMMAND ----------

comparison_df = spark.createDataFrame(
    comparison,
    [
        "table_name",
        "full_refresh_rows",
        "incremental_rows",
        "counts_match"
    ]
)

display(comparison_df)

# COMMAND ----------

for file_name, config in source_tables.items():

    merge_csv_to_bronze_incremental(
        file_name=file_name,
        table_name=config["table"],
        key_columns=config["keys"]
    )