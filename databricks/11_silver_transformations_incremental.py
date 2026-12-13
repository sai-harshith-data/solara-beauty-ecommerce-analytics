# Databricks notebook source
from delta.tables import DeltaTable
from pyspark.sql import functions as F

# COMMAND ----------

catalog_name = spark.sql(
    "SELECT current_catalog()"
).first()[0]

print("Catalog:", catalog_name)

spark.sql(f"""
CREATE SCHEMA IF NOT EXISTS `{catalog_name}`.silver_incremental
""")

# COMMAND ----------

def merge_to_silver(
    df,
    table_name,
    key_columns
):

    target_table = (
        f"{catalog_name}."
        f"silver_incremental."
        f"{table_name}"
    )

    print("\n" + "=" * 60)
    print(f"Processing silver_incremental.{table_name}")
    print("=" * 60)

    # -----------------------------
    # NULL business-key check
    # -----------------------------

    null_condition = None

    for key in key_columns:

        condition = F.col(key).isNull()

        null_condition = (
            condition
            if null_condition is None
            else null_condition | condition
        )

    null_count = (
        df
        .filter(null_condition)
        .count()
    )

    if null_count > 0:
        raise Exception(
            f"{table_name}: "
            f"{null_count} NULL business keys"
        )

    # -----------------------------
    # Duplicate-key check
    # -----------------------------

    duplicate_count = (
        df
        .groupBy(*key_columns)
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    if duplicate_count > 0:
        raise Exception(
            f"{table_name}: "
            f"{duplicate_count} duplicate keys"
        )

    source_count = df.count()

    print("Validated rows:", source_count)

    # -----------------------------
    # First load
    # -----------------------------

    if not spark.catalog.tableExists(
        target_table
    ):

        (
            df.write
            .format("delta")
            .mode("overwrite")
            .saveAsTable(target_table)
        )

        print(
            f"{target_table} created "
            f"with {source_count:,} rows"
        )

        return

    # -----------------------------
    # MERGE
    # -----------------------------

    before_count = (
        spark.table(target_table)
        .count()
    )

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

    (
        target.alias("target")
        .merge(
            df.alias("source"),
            merge_condition
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

    after_count = (
        spark.table(target_table)
        .count()
    )

    print("Before:", before_count)
    print("After:", after_count)
    print(
        "Net new rows:",
        after_count - before_count
    )

# COMMAND ----------

products = (
    spark.table(
        f"{catalog_name}.bronze_incremental.products"
    )
    .select(
        F.trim("product_id").alias("product_id"),
        F.trim("product_name").alias("product_name"),
        F.trim("category").alias("category"),

        F.col("unit_cost")
        .cast("decimal(10,2)")
        .alias("unit_cost"),

        F.col("selling_price")
        .cast("decimal(10,2)")
        .alias("selling_price"),

        F.to_date("launch_date")
        .alias("launch_date"),

        F.trim("product_status")
        .alias("product_status")
    )
)

# COMMAND ----------

valid_categories = [
    "Self Tan",
    "Face Tan",
    "Suncare",
    "Skincare",
    "Body Care",
    "Bundles"
]

valid_product_statuses = [
    "Active",
    "Discontinued"
]

# COMMAND ----------

products = (
    products
    .filter(
        F.col("product_id").isNotNull()
    )
    .filter(
        F.col("category")
        .isin(*valid_categories)
    )
    .filter(
        F.col("product_status")
        .isin(*valid_product_statuses)
    )
    .filter(
        F.col("selling_price") > 0
    )
    .filter(
        F.col("unit_cost") > 0
    )
    .filter(
        F.col("unit_cost")
        < F.col("selling_price")
    )
)

# COMMAND ----------

merge_to_silver(
    products,
    "products",
    ["product_id"]
)

# COMMAND ----------

customers = (
    spark.table(
        f"{catalog_name}.bronze_incremental.customers"
    )
    .select(
        F.trim("customer_id")
        .alias("customer_id"),

        F.to_date("signup_date")
        .alias("signup_date"),

        F.trim("country")
        .alias("country"),

        F.trim("state")
        .alias("state"),

        F.trim("age_group")
        .alias("age_group"),

        F.trim("acquisition_channel")
        .alias("acquisition_channel")
    )
)

# COMMAND ----------

valid_countries = [
    "Australia",
    "USA",
    "UK",
    "Canada",
    "Germany"
]

valid_age_groups = [
    "18-24",
    "25-34",
    "35-44",
    "45-54",
    "55+"
]

valid_acquisition_channels = [
    "Instagram",
    "Google",
    "TikTok",
    "Organic Search",
    "Direct",
    "Email",
    "Referral"
]

# COMMAND ----------

customers = (
    customers
    .filter(
        F.col("customer_id").isNotNull()
    )
    .filter(
        F.col("signup_date").isNotNull()
    )
    .filter(
        F.col("country")
        .isin(*valid_countries)
    )
    .filter(
        F.col("age_group")
        .isin(*valid_age_groups)
    )
    .filter(
        F.col("acquisition_channel")
        .isin(*valid_acquisition_channels)
    )
)

# COMMAND ----------

merge_to_silver(
    customers,
    "customers",
    ["customer_id"]
)

# COMMAND ----------

orders = (
    spark.table(
        f"{catalog_name}.bronze_incremental.orders"
    )
    .select(
        F.trim("order_id")
        .alias("order_id"),

        F.trim("customer_id")
        .alias("customer_id"),

        F.to_timestamp("order_timestamp")
        .alias("order_timestamp"),

        F.trim("sales_channel")
        .alias("sales_channel"),

        F.trim("country")
        .alias("country"),

        F.trim("currency")
        .alias("currency"),

        F.col("subtotal")
        .cast("decimal(12,2)")
        .alias("subtotal"),

        F.col("shipping_amount")
        .cast("decimal(12,2)")
        .alias("shipping_amount"),

        F.col("total_amount")
        .cast("decimal(12,2)")
        .alias("total_amount"),

        F.trim("order_status")
        .alias("order_status")
    )
)

# COMMAND ----------

valid_sales_channels = [
    "Shopify",
    "Amazon",
    "TikTok Shop",
    "Wholesale"
]

valid_order_statuses = [
    "Completed",
    "Cancelled",
    "Refunded",
    "Pending"
]

valid_currencies = [
    "AUD",
    "USD",
    "GBP",
    "CAD",
    "EUR"
]

# COMMAND ----------

orders = (
    orders
    .filter(
        F.col("order_id").isNotNull()
        & F.col("customer_id").isNotNull()
    )
    .filter(
        F.col("sales_channel")
        .isin(*valid_sales_channels)
    )
    .filter(
        F.col("order_status")
        .isin(*valid_order_statuses)
    )
    .filter(
        F.col("currency")
        .isin(*valid_currencies)
    )
    .filter(
        (F.col("subtotal") >= 0)
        & (F.col("shipping_amount") >= 0)
        & (F.col("total_amount") >= 0)
    )
    .filter(
        F.abs(
            F.col("total_amount")
            - (
                F.col("subtotal")
                + F.col("shipping_amount")
            )
        ) <= 0.01
    )
)

# COMMAND ----------

customer_reference = (
    spark.table(
        f"{catalog_name}.silver_incremental.customers"
    )
    .select(
        "customer_id",
        "signup_date"
    )
)

# COMMAND ----------

orders = (
    orders
    .join(
        customer_reference,
        on="customer_id",
        how="inner"
    )
    .filter(
        F.to_date("order_timestamp")
        >= F.col("signup_date")
    )
    .drop("signup_date")
)

# COMMAND ----------

merge_to_silver(
    orders,
    "orders",
    ["order_id"]
)

# COMMAND ----------

order_items = (
    spark.table(
        f"{catalog_name}.bronze_incremental.order_items"
    )
    .select(
        F.trim("order_item_id")
        .alias("order_item_id"),

        F.trim("order_id")
        .alias("order_id"),

        F.trim("product_id")
        .alias("product_id"),

        F.col("quantity")
        .cast("int")
        .alias("quantity"),

        F.col("unit_price")
        .cast("decimal(12,2)")
        .alias("unit_price"),

        F.col("discount_amount")
        .cast("decimal(12,2)")
        .alias("discount_amount"),

        F.col("line_total")
        .cast("decimal(12,2)")
        .alias("line_total")
    )
)

# COMMAND ----------

order_items = (
    order_items
    .filter(
        F.col("quantity") >= 1
    )
    .filter(
        F.col("unit_price") > 0
    )
    .filter(
        F.col("discount_amount") >= 0
    )
    .filter(
        F.col("line_total") >= 0
    )
    .filter(
        F.col("discount_amount")
        <= (
            F.col("quantity")
            * F.col("unit_price")
        )
    )
    .filter(
        F.abs(
            F.col("line_total")
            - (
                F.col("quantity")
                * F.col("unit_price")
                - F.col("discount_amount")
            )
        ) <= 0.01
    )
)

# COMMAND ----------

order_items = (
    order_items
    .join(
        spark.table(
            f"{catalog_name}.silver_incremental.orders"
        )
        .select("order_id"),
        on="order_id",
        how="inner"
    )
)

# COMMAND ----------

order_items = (
    order_items
    .join(
        spark.table(
            f"{catalog_name}.silver_incremental.products"
        )
        .select("product_id"),
        on="product_id",
        how="inner"
    )
)

# COMMAND ----------

merge_to_silver(
    order_items,
    "order_items",
    ["order_item_id"]
)

# COMMAND ----------

returns = (
    spark.table(
        f"{catalog_name}.bronze_incremental.returns"
    )
    .select(
        F.trim("return_id")
        .alias("return_id"),

        F.trim("order_id")
        .alias("order_id"),

        F.trim("product_id")
        .alias("product_id"),

        F.to_date("return_date")
        .alias("return_date"),

        F.col("return_quantity")
        .cast("int")
        .alias("return_quantity"),

        F.trim("return_reason")
        .alias("return_reason"),

        F.col("refund_amount")
        .cast("decimal(12,2)")
        .alias("refund_amount")
    )
)

# COMMAND ----------

order_reference = (
    spark.table(
        f"{catalog_name}.silver_incremental.orders"
    )
    .select(
        "order_id",
        "order_timestamp"
    )
)

# COMMAND ----------

returns = (
    returns
    .join(
        order_reference,
        on="order_id",
        how="inner"
    )
    .filter(
        F.col("return_date")
        >= F.to_date("order_timestamp")
    )
)

# COMMAND ----------

item_reference = (
    spark.table(
        f"{catalog_name}.silver_incremental.order_items"
    )
    .select(
        "order_id",
        "product_id",
        "quantity"
    )
)

# COMMAND ----------

returns = (
    returns
    .join(
        item_reference,
        on=[
            "order_id",
            "product_id"
        ],
        how="inner"
    )
    .filter(
        F.col("return_quantity")
        <= F.col("quantity")
    )
    .drop(
        "order_timestamp",
        "quantity"
    )
)

# COMMAND ----------

merge_to_silver(
    returns,
    "returns",
    ["return_id"]
)

# COMMAND ----------

web_sessions = (
    spark.table(
        f"{catalog_name}.bronze_incremental.web_sessions"
    )
    .select(
        F.trim("session_id")
        .alias("session_id"),

        F.trim("customer_id")
        .alias("customer_id"),

        F.to_timestamp("session_timestamp")
        .alias("session_timestamp"),

        F.trim("traffic_source")
        .alias("traffic_source"),

        F.trim("device")
        .alias("device"),

        F.trim("country")
        .alias("country"),

        F.trim("landing_page")
        .alias("landing_page"),

        F.col("product_views")
        .cast("int")
        .alias("product_views"),

        F.col("add_to_cart")
        .cast("int")
        .alias("add_to_cart"),

        F.col("checkout_started")
        .cast("int")
        .alias("checkout_started"),

        F.col("purchase")
        .cast("int")
        .alias("purchase"),

        F.trim("order_id")
        .alias("order_id")
    )
)

# COMMAND ----------

web_sessions = (
    web_sessions
    .filter(
        F.col("product_views") >= 0
    )
    .filter(
        F.col("add_to_cart").isin(0, 1)
        & F.col("checkout_started").isin(0, 1)
        & F.col("purchase").isin(0, 1)
    )
    .filter(
        (F.col("add_to_cart") == 0)
        | (F.col("product_views") >= 1)
    )
    .filter(
        (F.col("checkout_started") == 0)
        | (F.col("add_to_cart") == 1)
    )
    .filter(
        (F.col("purchase") == 0)
        | (F.col("checkout_started") == 1)
    )
)

# COMMAND ----------

valid_traffic_sources = [
    "Google Paid",
    "Google Organic",
    "Meta Ads",
    "TikTok",
    "Email",
    "Direct",
    "Referral"
]

valid_devices = [
    "Mobile",
    "Desktop",
    "Tablet"
]

# COMMAND ----------

valid_customers = (
    spark.table(
        f"{catalog_name}.silver_incremental.customers"
    )
    .select(
        F.col("customer_id")
        .alias("valid_customer_id")
    )
)

# COMMAND ----------

web_sessions = (
    web_sessions
    .join(
        valid_customers,
        web_sessions.customer_id
        == valid_customers.valid_customer_id,
        "left"
    )
    .filter(
        F.col("customer_id").isNull()
        | F.col("valid_customer_id").isNotNull()
    )
    .drop("valid_customer_id")
)

# COMMAND ----------

merge_to_silver(
    web_sessions,
    "web_sessions",
    ["session_id"]
)

# COMMAND ----------

marketing = (
    spark.table(
        f"{catalog_name}.bronze_incremental.marketing_campaigns"
    )
    .select(
        F.to_date("date")
        .alias("date"),

        F.trim("campaign_id")
        .alias("campaign_id"),

        F.trim("campaign_name")
        .alias("campaign_name"),

        F.trim("platform")
        .alias("platform"),

        F.trim("country")
        .alias("country"),

        F.col("impressions")
        .cast("long")
        .alias("impressions"),

        F.col("clicks")
        .cast("long")
        .alias("clicks"),

        F.col("spend")
        .cast("decimal(14,2)")
        .alias("spend"),

        F.col("conversions")
        .cast("long")
        .alias("conversions"),

        F.col("attributed_revenue")
        .cast("decimal(14,2)")
        .alias("attributed_revenue")
    )
)

# COMMAND ----------

marketing = (
    marketing
    .filter(
        (F.col("impressions") >= 0)
        & (F.col("clicks") >= 0)
        & (F.col("conversions") >= 0)
        & (F.col("spend") >= 0)
        & (F.col("attributed_revenue") >= 0)
    )
    .filter(
        F.col("clicks")
        <= F.col("impressions")
    )
    .filter(
        F.col("conversions")
        <= F.col("clicks")
    )
)

# COMMAND ----------

merge_to_silver(
    marketing,
    "marketing_campaigns",
    [
        "date",
        "campaign_id",
        "country"
    ]
)

# COMMAND ----------

inventory = (
    spark.table(
        f"{catalog_name}.bronze_incremental.inventory_snapshot"
    )
    .select(
        F.to_date("snapshot_date")
        .alias("snapshot_date"),

        F.trim("product_id")
        .alias("product_id"),

        F.trim("warehouse")
        .alias("warehouse"),

        F.col("stock_on_hand")
        .cast("int")
        .alias("stock_on_hand"),

        F.col("stock_in_transit")
        .cast("int")
        .alias("stock_in_transit"),

        F.col("reorder_point")
        .cast("int")
        .alias("reorder_point"),

        F.col("supplier_lead_time_days")
        .cast("int")
        .alias("supplier_lead_time_days")
    )
)

# COMMAND ----------

inventory = (
    inventory
    .filter(
        (F.col("stock_on_hand") >= 0)
        & (F.col("stock_in_transit") >= 0)
        & (F.col("reorder_point") >= 0)
        & (F.col("supplier_lead_time_days") >= 0)
    )
)

# COMMAND ----------

product_reference = (
    spark.table(
        f"{catalog_name}.silver_incremental.products"
    )
    .select(
        "product_id",
        "launch_date"
    )
)

# COMMAND ----------

inventory = (
    inventory
    .join(
        product_reference,
        on="product_id",
        how="inner"
    )
    .filter(
        F.col("snapshot_date")
        >= F.col("launch_date")
    )
    .drop("launch_date")
)

# COMMAND ----------

inventory = (
    inventory
    .withColumn(
        "below_reorder_point",
        F.col("stock_on_hand")
        <= F.col("reorder_point")
    )
)

# COMMAND ----------

merge_to_silver(
    inventory,
    "inventory_snapshot",
    [
        "snapshot_date",
        "product_id",
        "warehouse"
    ]
)

# COMMAND ----------

spark.sql(
    f"SHOW TABLES IN "
    f"`{catalog_name}`.silver_incremental"
).show(
    truncate=False
)

# COMMAND ----------

tables = [
    "products",
    "customers",
    "orders",
    "order_items",
    "returns",
    "web_sessions",
    "marketing_campaigns",
    "inventory_snapshot"
]

comparison = []

for table_name in tables:

    full_count = (
        spark.table(
            f"{catalog_name}.silver.{table_name}"
        )
        .count()
    )

    incremental_count = (
        spark.table(
            f"{catalog_name}.silver_incremental.{table_name}"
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