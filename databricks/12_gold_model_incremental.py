# Databricks notebook source
from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# COMMAND ----------

catalog_name = spark.sql(
    "SELECT current_catalog()"
).first()[0]

spark.sql(f"""
CREATE SCHEMA IF NOT EXISTS `{catalog_name}`.gold_incremental
""")

print("Catalog:", catalog_name)

# COMMAND ----------

def upsert_dimension(
    source_df,
    table_name,
    business_key,
    surrogate_key
):

    target_table = (
        f"{catalog_name}."
        f"gold_incremental."
        f"{table_name}"
    )

    print("\n" + "=" * 60)
    print(f"Processing {table_name}")
    print("=" * 60)

    # First load
    if not spark.catalog.tableExists(target_table):

        window_spec = Window.orderBy(business_key)

        initial_df = (
            source_df
            .withColumn(
                surrogate_key,
                F.row_number().over(window_spec)
            )
        )

        (
            initial_df.write
            .format("delta")
            .mode("overwrite")
            .saveAsTable(target_table)
        )

        print(
            f"{table_name} created: "
            f"{initial_df.count():,} rows"
        )

        return

    # Existing key mapping
    existing_keys = (
        spark.table(target_table)
        .select(
            business_key,
            surrogate_key
        )
    )

    # Existing dimension members
    existing_rows = (
        source_df
        .join(
            existing_keys,
            on=business_key,
            how="inner"
        )
    )

    # New dimension members
    new_rows = (
        source_df
        .join(
            existing_keys,
            on=business_key,
            how="left_anti"
        )
    )

    max_key = (
        spark.table(target_table)
        .agg(
            F.max(surrogate_key)
            .alias("max_key")
        )
        .first()["max_key"]
    )

    max_key = max_key or 0

    new_window = Window.orderBy(business_key)

    new_rows = (
        new_rows
        .withColumn(
            surrogate_key,
            F.row_number().over(new_window)
            + F.lit(max_key)
        )
    )

    merge_source = (
        existing_rows
        .unionByName(new_rows)
    )

    target = DeltaTable.forName(
        spark,
        target_table
    )

    (
        target.alias("target")
        .merge(
            merge_source.alias("source"),
            f"target.`{business_key}` = "
            f"source.`{business_key}`"
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

    print(
        f"{table_name}: "
        f"{spark.table(target_table).count():,} rows"
    )

# COMMAND ----------

customers = (
    spark.table(
        f"{catalog_name}.silver_incremental.customers"
    )
    .select(
        "customer_id",
        "signup_date",
        "country",
        "state",
        "age_group",
        "acquisition_channel"
    )
)

# COMMAND ----------

upsert_dimension(
    customers,
    "dim_customer",
    "customer_id",
    "customer_key"
)

# COMMAND ----------

products = (
    spark.table(
        f"{catalog_name}.silver_incremental.products"
    )
    .select(
        "product_id",
        "product_name",
        "category",
        "unit_cost",
        "selling_price",
        "launch_date",
        "product_status"
    )
)

# COMMAND ----------

upsert_dimension(
    products,
    "dim_product",
    "product_id",
    "product_key"
)

# COMMAND ----------

orders = spark.table(
    f"{catalog_name}.silver_incremental.orders"
)

# COMMAND ----------

date_range = (
    orders
    .agg(
        F.min(
            F.to_date("order_timestamp")
        ).alias("min_date"),

        F.max(
            F.to_date("order_timestamp")
        ).alias("max_date")
    )
    .first()
)

min_date = date_range["min_date"]
max_date = date_range["max_date"]

print(min_date, max_date)

# COMMAND ----------

dim_date_source = spark.sql(
    f"""
    SELECT explode(
        sequence(
            DATE('{min_date}'),
            DATE('{max_date}'),
            INTERVAL 1 DAY
        )
    ) AS date
    """
)

# COMMAND ----------

dim_date_source = (
    dim_date_source
    .withColumn(
        "date_key",
        F.date_format(
            "date",
            "yyyyMMdd"
        ).cast("int")
    )
    .withColumn(
        "year",
        F.year("date")
    )
    .withColumn(
        "quarter",
        F.quarter("date")
    )
    .withColumn(
        "month_number",
        F.month("date")
    )
    .withColumn(
        "month_name",
        F.date_format(
            "date",
            "MMMM"
        )
    )
    .withColumn(
        "day_of_month",
        F.dayofmonth("date")
    )
    .withColumn(
        "day_name",
        F.date_format(
            "date",
            "EEEE"
        )
    )
    .withColumn(
        "day_of_week",
        F.dayofweek("date")
    )
    .withColumn(
        "is_weekend",
        F.dayofweek("date").isin(
            [1, 7]
        )
    )
)

# COMMAND ----------

def merge_gold_table(
    source_df,
    table_name,
    key_columns
):

    target_table = (
        f"{catalog_name}."
        f"gold_incremental."
        f"{table_name}"
    )

    duplicate_count = (
        source_df
        .groupBy(*key_columns)
        .count()
        .filter(
            F.col("count") > 1
        )
        .count()
    )

    if duplicate_count > 0:
        raise Exception(
            f"{table_name}: "
            f"duplicate merge keys detected"
        )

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
            f"{table_name} created: "
            f"{source_df.count():,} rows"
        )

        return

    merge_condition = " AND ".join(
        [
            f"target.`{key}` = source.`{key}`"
            for key in key_columns
        ]
    )

    target = DeltaTable.forName(
        spark,
        target_table
    )

    before = (
        spark.table(target_table)
        .count()
    )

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

    after = (
        spark.table(target_table)
        .count()
    )

    print(
        f"{table_name}: "
        f"{before:,} → {after:,}"
    )

# COMMAND ----------

merge_gold_table(
    dim_date_source,
    "dim_date",
    ["date_key"]
)

# COMMAND ----------

orders = spark.table(
    f"{catalog_name}.silver_incremental.orders"
)

order_items = spark.table(
    f"{catalog_name}.silver_incremental.order_items"
)

# COMMAND ----------

sales_base = (
    order_items
    .join(
        orders.select(
            "order_id",
            "customer_id",
            "order_timestamp",
            "sales_channel",
            "country",
            "order_status"
        ),
        on="order_id",
        how="inner"
    )
)

# COMMAND ----------

sales_base = (
    sales_base
    .join(
        spark.table(
            f"{catalog_name}.gold_incremental.dim_customer"
        )
        .select(
            "customer_id",
            "customer_key"
        ),
        on="customer_id",
        how="inner"
    )
)

# COMMAND ----------

sales_base = (
    sales_base
    .join(
        spark.table(
            f"{catalog_name}.gold_incremental.dim_product"
        )
        .select(
            "product_id",
            "product_key",
            "unit_cost"
        ),
        on="product_id",
        how="inner"
    )
)

# COMMAND ----------

fact_sales = (
    sales_base
    .withColumn(
        "date_key",
        F.date_format(
            F.to_date("order_timestamp"),
            "yyyyMMdd"
        ).cast("int")
    )
    .withColumn(
        "cost_amount",
        (
            F.col("quantity")
            * F.col("unit_cost")
        ).cast("decimal(14,2)")
    )
    .withColumn(
        "gross_profit",
        (
            F.col("line_total")
            - F.col("cost_amount")
        ).cast("decimal(14,2)")
    )
    .select(
        "order_item_id",
        "order_id",
        "date_key",
        "customer_key",
        "product_key",
        "sales_channel",
        "country",
        "order_status",
        "quantity",
        "unit_price",
        "discount_amount",
        F.col("line_total")
        .alias("net_sales"),
        "cost_amount",
        "gross_profit"
    )
)

# COMMAND ----------

merge_gold_table(
    fact_sales,
    "fact_sales",
    ["order_item_id"]
)

# COMMAND ----------

marketing = spark.table(
    f"{catalog_name}.silver_incremental.marketing_campaigns"
)

# COMMAND ----------

fact_marketing = (
    marketing
    .withColumn(
        "date_key",
        F.date_format(
            "date",
            "yyyyMMdd"
        ).cast("int")
    )
    .withColumn(
        "ctr",
        F.when(
            F.col("impressions") > 0,
            F.col("clicks")
            / F.col("impressions")
        ).otherwise(0)
    )
    .withColumn(
        "cpc",
        F.when(
            F.col("clicks") > 0,
            F.col("spend")
            / F.col("clicks")
        )
    )
    .withColumn(
        "conversion_rate",
        F.when(
            F.col("clicks") > 0,
            F.col("conversions")
            / F.col("clicks")
        ).otherwise(0)
    )
    .withColumn(
        "roas",
        F.when(
            F.col("spend") > 0,
            F.col("attributed_revenue")
            / F.col("spend")
        )
    )
    .select(
        "date_key",
        "campaign_id",
        "campaign_name",
        "platform",
        "country",
        "impressions",
        "clicks",
        "spend",
        "conversions",
        "attributed_revenue",
        "ctr",
        "cpc",
        "conversion_rate",
        "roas"
    )
)

# COMMAND ----------

merge_gold_table(
    fact_marketing,
    "fact_marketing",
    [
        "date_key",
        "campaign_id",
        "country"
    ]
)

# COMMAND ----------

web = spark.table(
    f"{catalog_name}.silver_incremental.web_sessions"
)

# COMMAND ----------

fact_web_sessions = (
    web
    .join(
        spark.table(
            f"{catalog_name}.gold_incremental.dim_customer"
        )
        .select(
            "customer_id",
            "customer_key"
        ),
        on="customer_id",
        how="left"
    )
    .withColumn(
        "date_key",
        F.date_format(
            F.to_date("session_timestamp"),
            "yyyyMMdd"
        ).cast("int")
    )
    .select(
        "session_id",
        "date_key",
        "customer_key",
        "session_timestamp",
        "traffic_source",
        "device",
        "country",
        "landing_page",
        "product_views",
        "add_to_cart",
        "checkout_started",
        "purchase",
        "order_id"
    )
)

# COMMAND ----------

merge_gold_table(
    fact_web_sessions,
    "fact_web_sessions",
    ["session_id"]
)

# COMMAND ----------

inventory = spark.table(
    f"{catalog_name}.silver_incremental.inventory_snapshot"
)

# COMMAND ----------

fact_inventory = (
    inventory
    .join(
        spark.table(
            f"{catalog_name}.gold_incremental.dim_product"
        )
        .select(
            "product_id",
            "product_key"
        ),
        on="product_id",
        how="inner"
    )
    .withColumn(
        "date_key",
        F.date_format(
            "snapshot_date",
            "yyyyMMdd"
        ).cast("int")
    )
    .withColumn(
        "total_inventory",
        F.col("stock_on_hand")
        + F.col("stock_in_transit")
    )
    .withColumn(
        "stock_vs_reorder",
        F.col("stock_on_hand")
        - F.col("reorder_point")
    )
    .select(
        "date_key",
        "product_key",
        "warehouse",
        "stock_on_hand",
        "stock_in_transit",
        "total_inventory",
        "reorder_point",
        "stock_vs_reorder",
        "supplier_lead_time_days",
        "below_reorder_point"
    )
)

# COMMAND ----------

merge_gold_table(
    fact_inventory,
    "fact_inventory",
    [
        "date_key",
        "product_key",
        "warehouse"
    ]
)

# COMMAND ----------

returns = spark.table(
    f"{catalog_name}.silver_incremental.returns"
)

# COMMAND ----------

returns_base = (
    returns
    .join(
        orders.select(
            "order_id",
            "customer_id"
        ),
        on="order_id",
        how="inner"
    )
)

# COMMAND ----------

returns_base = (
    returns_base
    .join(
        spark.table(
            f"{catalog_name}.gold_incremental.dim_customer"
        )
        .select(
            "customer_id",
            "customer_key"
        ),
        on="customer_id",
        how="inner"
    )
)

# COMMAND ----------

returns_base = (
    returns_base
    .join(
        spark.table(
            f"{catalog_name}.gold_incremental.dim_product"
        )
        .select(
            "product_id",
            "product_key",
            "unit_cost"
        ),
        on="product_id",
        how="inner"
    )
)

# COMMAND ----------

fact_returns = (
    returns_base
    .withColumn(
        "date_key",
        F.date_format(
            "return_date",
            "yyyyMMdd"
        ).cast("int")
    )
    .withColumn(
        "returned_cost_amount",
        (
            F.col("return_quantity")
            * F.col("unit_cost")
        ).cast("decimal(14,2)")
    )
    .select(
        "return_id",
        "order_id",
        "date_key",
        "customer_key",
        "product_key",
        "return_quantity",
        "return_reason",
        "refund_amount",
        "returned_cost_amount"
    )
)

# COMMAND ----------

merge_gold_table(
    fact_returns,
    "fact_returns",
    ["return_id"]
)

# COMMAND ----------

spark.sql(
    f"SHOW TABLES IN "
    f"`{catalog_name}`.gold_incremental"
).show(
    truncate=False
)

# COMMAND ----------

gold_tables = [
    "dim_customer",
    "dim_product",
    "fact_sales",
    "fact_marketing",
    "fact_web_sessions",
    "fact_inventory",
    "fact_returns"
]

comparison = []

for table_name in gold_tables:

    full_count = (
        spark.table(
            f"{catalog_name}.gold.{table_name}"
        ).count()
    )

    incremental_count = (
        spark.table(
            f"{catalog_name}."
            f"gold_incremental."
            f"{table_name}"
        ).count()
    )

    comparison.append(
        (
            table_name,
            full_count,
            incremental_count,
            full_count == incremental_count
        )
    )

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