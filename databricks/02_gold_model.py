# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# COMMAND ----------

customers = spark.table("silver.customers")

# COMMAND ----------

customer_window = Window.orderBy("customer_id")

dim_customer = (
    customers
    .select(
        "customer_id",
        "signup_date",
        "country",
        "state",
        "age_group",
        "acquisition_channel"
    )
    .withColumn(
        "customer_key",
        F.row_number().over(customer_window)
    )
    .select(
        "customer_key",
        "customer_id",
        "signup_date",
        "country",
        "state",
        "age_group",
        "acquisition_channel"
    )
)

# COMMAND ----------

display(dim_customer)

# COMMAND ----------

(
    dim_customer
    .write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("gold.dim_customer")
)

# COMMAND ----------

products = spark.table("silver.products")

# COMMAND ----------

product_window = Window.orderBy("product_id")

dim_product = (
    products
    .select(
        "product_id",
        "product_name",
        "category",
        "unit_cost",
        "selling_price",
        "launch_date",
        "product_status"
    )
    .withColumn(
        "product_key",
        F.row_number().over(product_window)
    )
    .select(
        "product_key",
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

(
    dim_product
    .write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("gold.dim_product")
)

# COMMAND ----------

display(
    spark.table("gold.dim_product")
)

# COMMAND ----------

orders = spark.table("silver.orders")

date_range = (
    orders
    .select(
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

dim_date = (
    spark.sql(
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
)

# COMMAND ----------

dim_date = (
    dim_date
    .withColumn(
        "date_key",
        F.date_format("date", "yyyyMMdd").cast("int")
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
        F.date_format("date", "MMMM")
    )
    .withColumn(
        "day_of_month",
        F.dayofmonth("date")
    )
    .withColumn(
        "day_name",
        F.date_format("date", "EEEE")
    )
    .withColumn(
        "day_of_week",
        F.dayofweek("date")
    )
    .withColumn(
        "is_weekend",
        F.dayofweek("date").isin([1, 7])
    )
)

# COMMAND ----------

(
    dim_date
    .write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("gold.dim_date")
)

# COMMAND ----------

orders = spark.table("silver.orders")
order_items = spark.table("silver.order_items")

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
        dim_customer.select(
            "customer_key",
            "customer_id"
        ),
        on="customer_id",
        how="inner"
    )
)

# COMMAND ----------

sales_base = (
    sales_base
    .join(
        dim_product.select(
            "product_key",
            "product_id",
            "unit_cost"
        ),
        on="product_id",
        how="inner"
    )
)

# COMMAND ----------

sales_base = (
    sales_base
    .withColumn(
        "order_date",
        F.to_date("order_timestamp")
    )
    .withColumn(
        "date_key",
        F.date_format(
            "order_date",
            "yyyyMMdd"
        ).cast("int")
    )
)

# COMMAND ----------

sales_base = (
    sales_base
    .withColumn(
        "cost_amount",
        (
            F.col("quantity")
            * F.col("unit_cost")
        ).cast("decimal(14,2)")
    )
)

# COMMAND ----------

sales_base = (
    sales_base
    .withColumn(
        "gross_profit",
        (
            F.col("line_total")
            - F.col("cost_amount")
        ).cast("decimal(14,2)")
    )
)

# COMMAND ----------

fact_sales = (
    sales_base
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
        F.col("line_total").alias("net_sales"),
        "cost_amount",
        "gross_profit"
    )
)

# COMMAND ----------

display(fact_sales)

# COMMAND ----------

(
    fact_sales
    .write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("gold.fact_sales")
)

# COMMAND ----------

print(
    "Silver order items:",
    spark.table("silver.order_items").count()
)

print(
    "Gold fact sales:",
    spark.table("gold.fact_sales").count()
)

# COMMAND ----------

spark.table("gold.fact_sales").agg(
    F.sum("net_sales").alias("Revenue"),
    F.sum("cost_amount").alias("Cost"),
    F.sum("gross_profit").alias("Gross Profit")
).show()

# COMMAND ----------

marketing = spark.table("silver.marketing_campaigns")

# COMMAND ----------

fact_marketing = (
    marketing
    .withColumn(
        "date_key",
        F.date_format("date", "yyyyMMdd").cast("int")
    )
)

# COMMAND ----------

fact_marketing = (
    fact_marketing
    .withColumn(
        "ctr",
        F.when(
            F.col("impressions") > 0,
            F.col("clicks") / F.col("impressions")
        ).otherwise(0)
    )
)

# COMMAND ----------

fact_marketing = (
    fact_marketing
    .withColumn(
        "cpc",
        F.when(
            F.col("clicks") > 0,
            F.col("spend") / F.col("clicks")
        )
    )
)

# COMMAND ----------

fact_marketing = (
    fact_marketing
    .withColumn(
        "conversion_rate",
        F.when(
            F.col("clicks") > 0,
            F.col("conversions") / F.col("clicks")
        ).otherwise(0)
    )
)

# COMMAND ----------

fact_marketing = (
    fact_marketing
    .withColumn(
        "roas",
        F.when(
            F.col("spend") > 0,
            F.col("attributed_revenue") / F.col("spend")
        )
    )
)

# COMMAND ----------

fact_marketing = (
    fact_marketing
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

(
    fact_marketing
    .write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("gold.fact_marketing")
)

# COMMAND ----------

web = spark.table("silver.web_sessions")

# COMMAND ----------

customer_keys = (
    spark.table("gold.dim_customer")
    .select(
        "customer_id",
        "customer_key"
    )
)

# COMMAND ----------

web_fact_base = (
    web
    .join(
        customer_keys,
        on="customer_id",
        how="left"
    )
)

# COMMAND ----------

web_fact_base = (
    web_fact_base
    .withColumn(
        "date_key",
        F.date_format(
            F.to_date("session_timestamp"),
            "yyyyMMdd"
        ).cast("int")
    )
)

# COMMAND ----------

fact_web_sessions = (
    web_fact_base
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

(
    fact_web_sessions
    .write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("gold.fact_web_sessions")
)

# COMMAND ----------

inventory = spark.table("silver.inventory_snapshot")

# COMMAND ----------

product_keys = (
    spark.table("gold.dim_product")
    .select(
        "product_id",
        "product_key"
    )
)

# COMMAND ----------

inventory_base = (
    inventory
    .join(
        product_keys,
        on="product_id",
        how="inner"
    )
)

# COMMAND ----------

inventory_base = (
    inventory_base
    .withColumn(
        "date_key",
        F.date_format(
            "snapshot_date",
            "yyyyMMdd"
        ).cast("int")
    )
)

# COMMAND ----------

inventory_base = (
    inventory_base
    .withColumn(
        "total_inventory",
        F.col("stock_on_hand")
        + F.col("stock_in_transit")
    )
)

# COMMAND ----------

inventory_base = (
    inventory_base
    .withColumn(
        "stock_vs_reorder",
        F.col("stock_on_hand")
        - F.col("reorder_point")
    )
)

# COMMAND ----------

fact_inventory = (
    inventory_base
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

(
    fact_inventory
    .write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("gold.fact_inventory")
)

# COMMAND ----------

returns = spark.table("silver.returns")

# COMMAND ----------

order_customers = (
    spark.table("silver.orders")
    .select(
        "order_id",
        "customer_id"
    )
)

# COMMAND ----------

returns_base = (
    returns
    .join(
        order_customers,
        on="order_id",
        how="inner"
    )
)

# COMMAND ----------

returns_base = (
    returns_base
    .join(
        spark.table("gold.dim_customer")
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
        spark.table("gold.dim_product")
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

returns_base = (
    returns_base
    .withColumn(
        "date_key",
        F.date_format(
            "return_date",
            "yyyyMMdd"
        ).cast("int")
    )
)

# COMMAND ----------

returns_base = (
    returns_base
    .withColumn(
        "returned_cost_amount",
        (
            F.col("return_quantity")
            * F.col("unit_cost")
        ).cast("decimal(14,2)")
    )
)

# COMMAND ----------

fact_returns = (
    returns_base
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

(
    fact_returns
    .write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("gold.fact_returns")
)

# COMMAND ----------

spark.sql(
    "SHOW TABLES IN gold"
).show(truncate=False)

# COMMAND ----------

gold_tables = [
    "dim_customer",
    "dim_product",
    "dim_date",
    "fact_sales",
    "fact_marketing",
    "fact_web_sessions",
    "fact_inventory",
    "fact_returns"
]

for table in gold_tables:

    count = spark.table(
        f"gold.{table}"
    ).count()

    print(
        f"{table}: {count:,}"
    )