# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql.types import (
    IntegerType,
    DecimalType,
    DateType,
    TimestampType
)

# COMMAND ----------

products_bronze = spark.table("bronze.products")

# COMMAND ----------

products_bronze.printSchema()

# COMMAND ----------

products_silver = (
    products_bronze
    .withColumn(
        "unit_cost",
        F.col("unit_cost").cast("decimal(10,2)")
    )
    .withColumn(
        "selling_price",
        F.col("selling_price").cast("decimal(10,2)")
    )
    .withColumn(
        "launch_date",
        F.to_date("launch_date")
    )
)

# COMMAND ----------

products_silver.printSchema()

# COMMAND ----------

products_silver = (
    products_silver
    .dropDuplicates(["product_id"])
)

# COMMAND ----------

products_silver = (
    products_silver
    .filter(
        F.col("product_id").isNotNull()
    )
)

# COMMAND ----------

products_silver = (
    products_silver
    .withColumn(
        "product_name",
        F.trim("product_name")
    )
    .withColumn(
        "category",
        F.trim("category")
    )
    .withColumn(
        "product_status",
        F.trim("product_status")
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

# COMMAND ----------

products_silver = (
    products_silver
    .filter(
        F.col("category").isin(valid_categories)
    )
    .filter(
        F.col("product_status").isin(
            ["Active", "Discontinued"]
        )
    )
    .filter(
        F.col("selling_price") > 0
    )
    .filter(
        F.col("unit_cost") > 0
    )
    .filter(
        F.col("unit_cost") < F.col("selling_price")
    )
)

# COMMAND ----------

display(products_silver)

# COMMAND ----------

products_silver.count()

# COMMAND ----------

(
    products_silver
    .write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("silver.products")
)

# COMMAND ----------

display(
    spark.table("silver.products")
)

# COMMAND ----------

spark.table("silver.products").printSchema()

# COMMAND ----------

customers_bronze = spark.table("bronze.customers")

# COMMAND ----------

customers_bronze.printSchema()

# COMMAND ----------

customers_silver = (
    customers_bronze
    .withColumn(
        "signup_date",
        F.to_date("signup_date")
    )
)

# COMMAND ----------

customers_silver = (
    customers_silver
    .dropDuplicates(["customer_id"])
)

# COMMAND ----------

customers_silver = (
    customers_silver
    .filter(
        F.col("customer_id").isNotNull()
    )
)

# COMMAND ----------

customers_silver = (
    customers_silver
    .withColumn(
        "customer_id",
        F.trim("customer_id")
    )
    .withColumn(
        "country",
        F.trim("country")
    )
    .withColumn(
        "state",
        F.trim("state")
    )
    .withColumn(
        "age_group",
        F.trim("age_group")
    )
    .withColumn(
        "acquisition_channel",
        F.trim("acquisition_channel")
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

# COMMAND ----------

valid_age_groups = [
    "18-24",
    "25-34",
    "35-44",
    "45-54",
    "55+"
]

# COMMAND ----------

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

customers_silver = (
    customers_silver
    .filter(
        F.col("country").isin(valid_countries)
    )
    .filter(
        F.col("age_group").isin(valid_age_groups)
    )
    .filter(
        F.col("acquisition_channel").isin(
            valid_acquisition_channels
        )
    )
    .filter(
        F.col("signup_date").isNotNull()
    )
)

# COMMAND ----------

bronze_count = spark.table(
    "bronze.customers"
).count()

# COMMAND ----------

silver_count = customers_silver.count()

# COMMAND ----------

print("Bronze customers:", bronze_count)
print("Silver customers:", silver_count)

# COMMAND ----------

customers_silver.groupBy(
    "customer_id"
).count().filter(
    F.col("count") > 1
).show()

# COMMAND ----------

customers_silver.groupBy(
    "country"
).count().orderBy(
    F.desc("count")
).show()

# COMMAND ----------

customers_silver.groupBy(
    "acquisition_channel"
).count().orderBy(
    F.desc("count")
).show()

# COMMAND ----------

(
    customers_silver
    .write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("silver.customers")
)

# COMMAND ----------

display(
    spark.table("silver.customers")
)

# COMMAND ----------

spark.table(
    "silver.customers"
).printSchema()

# COMMAND ----------

orders_bronze = spark.table("bronze.orders")

# COMMAND ----------

orders_bronze.printSchema()

# COMMAND ----------

orders_silver = (
    orders_bronze
    .withColumn(
        "order_timestamp",
        F.to_timestamp("order_timestamp")
    )
    .withColumn(
        "subtotal",
        F.col("subtotal").cast("decimal(12,2)")
    )
    .withColumn(
        "shipping_amount",
        F.col("shipping_amount").cast("decimal(12,2)")
    )
    .withColumn(
        "total_amount",
        F.col("total_amount").cast("decimal(12,2)")
    )
)

# COMMAND ----------

orders_silver.printSchema()

# COMMAND ----------

orders_silver = (
    orders_silver
    .withColumn("order_id", F.trim("order_id"))
    .withColumn("customer_id", F.trim("customer_id"))
    .withColumn("sales_channel", F.trim("sales_channel"))
    .withColumn("country", F.trim("country"))
    .withColumn("currency", F.trim("currency"))
    .withColumn("order_status", F.trim("order_status"))
)

# COMMAND ----------

orders_silver = (
    orders_silver
    .dropDuplicates(["order_id"])
)

# COMMAND ----------

orders_silver = (
    orders_silver
    .filter(F.col("order_id").isNotNull())
    .filter(F.col("customer_id").isNotNull())
)

# COMMAND ----------

valid_sales_channels = [
    "Shopify",
    "Amazon",
    "TikTok Shop",
    "Wholesale"
]

# COMMAND ----------

valid_order_statuses = [
    "Completed",
    "Cancelled",
    "Refunded",
    "Pending"
]

# COMMAND ----------

valid_currencies = [
    "AUD",
    "USD",
    "GBP",
    "CAD",
    "EUR"
]

# COMMAND ----------

orders_silver = (
    orders_silver
    .filter(
        F.col("sales_channel").isin(valid_sales_channels)
    )
    .filter(
        F.col("order_status").isin(valid_order_statuses)
    )
    .filter(
        F.col("currency").isin(valid_currencies)
    )
    .filter(
        F.col("order_timestamp").isNotNull()
    )
    .filter(
        F.col("subtotal") >= 0
    )
    .filter(
        F.col("shipping_amount") >= 0
    )
    .filter(
        F.col("total_amount") >= 0
    )
)

# COMMAND ----------

orders_silver = (
    orders_silver
    .filter(
        F.abs(
            F.col("total_amount")
            -
            (
                F.col("subtotal")
                + F.col("shipping_amount")
            )
        ) <= 0.01
    )
)

# COMMAND ----------

valid_customers = (
    spark.table("silver.customers")
    .select("customer_id")
)

# COMMAND ----------

orders_silver = (
    orders_silver
    .join(
        valid_customers,
        on="customer_id",
        how="inner"
    )
)

# COMMAND ----------

customer_dates = (
    spark.table("silver.customers")
    .select(
        "customer_id",
        "signup_date"
    )
)

# COMMAND ----------

orders_silver = (
    orders_silver
    .join(
        customer_dates,
        on="customer_id",
        how="left"
    )
)

# COMMAND ----------

orders_silver = (
    orders_silver
    .filter(
        F.to_date("order_timestamp")
        >= F.col("signup_date")
    )
)

# COMMAND ----------

orders_silver = (
    orders_silver
    .drop("signup_date")
)

# COMMAND ----------

bronze_count = spark.table(
    "bronze.orders"
).count()

silver_count = orders_silver.count()

print("Bronze orders:", bronze_count)
print("Silver orders:", silver_count)
print("Removed:", bronze_count - silver_count)

# COMMAND ----------

(
    orders_silver
    .write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("silver.orders")
)

# COMMAND ----------

display(
    spark.table("silver.orders")
)

# COMMAND ----------

spark.table(
    "silver.orders"
).printSchema()

# COMMAND ----------

order_items_bronze = spark.table("bronze.order_items")

# COMMAND ----------

order_items_bronze.printSchema()

# COMMAND ----------

order_items_silver = (
    order_items_bronze
    .withColumn(
        "quantity",
        F.col("quantity").cast("int")
    )
    .withColumn(
        "unit_price",
        F.col("unit_price").cast("decimal(12,2)")
    )
    .withColumn(
        "discount_amount",
        F.col("discount_amount").cast("decimal(12,2)")
    )
    .withColumn(
        "line_total",
        F.col("line_total").cast("decimal(12,2)")
    )
)

# COMMAND ----------

order_items_silver = (
    order_items_silver
    .withColumn(
        "order_item_id",
        F.trim("order_item_id")
    )
    .withColumn(
        "order_id",
        F.trim("order_id")
    )
    .withColumn(
        "product_id",
        F.trim("product_id")
    )
)

# COMMAND ----------

order_items_silver = (
    order_items_silver
    .dropDuplicates(["order_item_id"])
)

# COMMAND ----------

order_items_silver = (
    order_items_silver
    .filter(F.col("order_item_id").isNotNull())
    .filter(F.col("order_id").isNotNull())
    .filter(F.col("product_id").isNotNull())
)

# COMMAND ----------

order_items_silver = (
    order_items_silver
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
)

# COMMAND ----------

order_items_silver = (
    order_items_silver
    .filter(
        F.col("discount_amount")
        <=
        (
            F.col("quantity")
            * F.col("unit_price")
        )
    )
)

# COMMAND ----------

order_items_silver = (
    order_items_silver
    .filter(
        F.abs(
            F.col("line_total")
            -
            (
                (
                    F.col("quantity")
                    * F.col("unit_price")
                )
                -
                F.col("discount_amount")
            )
        ) <= 0.01
    )
)

# COMMAND ----------

valid_orders = (
    spark.table("silver.orders")
    .select("order_id")
)

# COMMAND ----------

order_items_silver = (
    order_items_silver
    .join(
        valid_orders,
        on="order_id",
        how="inner"
    )
)

# COMMAND ----------

valid_products = (
    spark.table("silver.products")
    .select("product_id")
)

# COMMAND ----------

order_items_silver = (
    order_items_silver
    .join(
        valid_products,
        on="product_id",
        how="inner"
    )
)

# COMMAND ----------

bronze_count = spark.table(
    "bronze.order_items"
).count()

silver_count = order_items_silver.count()

print("Bronze order items:", bronze_count)
print("Silver order items:", silver_count)
print("Removed:", bronze_count - silver_count)


# COMMAND ----------

order_items_silver.groupBy(
    "order_item_id"
).count().filter(
    F.col("count") > 1
).show()

# COMMAND ----------

(
    order_items_silver
    .write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("silver.order_items")
)

# COMMAND ----------

spark.table(
    "silver.order_items"
).printSchema()


# COMMAND ----------

returns_bronze = spark.table("bronze.returns")

# COMMAND ----------

returns_bronze.printSchema()

# COMMAND ----------

returns_silver = (
    returns_bronze
    .withColumn(
        "return_date",
        F.to_date("return_date")
    )
    .withColumn(
        "return_quantity",
        F.col("return_quantity").cast("int")
    )
    .withColumn(
        "refund_amount",
        F.col("refund_amount").cast("decimal(12,2)")
    )
)

# COMMAND ----------

returns_silver = (
    returns_silver
    .withColumn("return_id", F.trim("return_id"))
    .withColumn("order_id", F.trim("order_id"))
    .withColumn("product_id", F.trim("product_id"))
    .withColumn("return_reason", F.trim("return_reason"))
)

# COMMAND ----------

returns_silver = (
    returns_silver
    .dropDuplicates(["return_id"])
)

# COMMAND ----------

returns_silver = (
    returns_silver
    .filter(F.col("return_id").isNotNull())
    .filter(F.col("order_id").isNotNull())
    .filter(F.col("product_id").isNotNull())
)

# COMMAND ----------

valid_return_reasons = [
    "Changed Mind",
    "Wrong Product",
    "Damaged",
    "Delivery Issue",
    "Product Expectation",
    "Other"
]

# COMMAND ----------

returns_silver = (
    returns_silver
    .filter(
        F.col("return_reason").isin(valid_return_reasons)
    )
)

# COMMAND ----------

returns_silver = (
    returns_silver
    .filter(
        F.col("return_quantity") >= 1
    )
    .filter(
        F.col("refund_amount") >= 0
    )
    .filter(
        F.col("return_date").isNotNull()
    )
)

# COMMAND ----------

valid_orders = (
    spark.table("silver.orders")
    .select(
        "order_id",
        "order_timestamp"
    )
)

# COMMAND ----------

returns_silver = (
    returns_silver
    .join(
        valid_orders,
        on="order_id",
        how="inner"
    )
)

# COMMAND ----------

returns_silver = (
    returns_silver
    .filter(
        F.col("return_date")
        >= F.to_date("order_timestamp")
    )
)

# COMMAND ----------

valid_order_products = (
    spark.table("silver.order_items")
    .select(
        "order_id",
        "product_id",
        "quantity"
    )
)

# COMMAND ----------

returns_silver = (
    returns_silver
    .join(
        valid_order_products,
        on=["order_id", "product_id"],
        how="inner"
    )
)

# COMMAND ----------

returns_silver = (
    returns_silver
    .filter(
        F.col("return_quantity")
        <=
        F.col("quantity")
    )
)

# COMMAND ----------

returns_silver = (
    returns_silver
    .drop(
        "order_timestamp",
        "quantity"
    )
)

# COMMAND ----------

bronze_count = spark.table(
    "bronze.returns"
).count()

silver_count = returns_silver.count()

print("Bronze returns:", bronze_count)
print("Silver returns:", silver_count)
print("Removed:", bronze_count - silver_count)

# COMMAND ----------

(
    returns_silver
    .write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("silver.returns")
)

# COMMAND ----------

display(
    spark.table("silver.returns")
)

# COMMAND ----------

spark.table(
    "silver.returns"
).printSchema()

# COMMAND ----------

web_bronze = spark.table("bronze.web_sessions")

web_bronze.printSchema()

# COMMAND ----------

web_silver = (
    web_bronze
    .withColumn(
        "session_timestamp",
        F.to_timestamp("session_timestamp")
    )
    .withColumn(
        "product_views",
        F.col("product_views").cast("int")
    )
    .withColumn(
        "add_to_cart",
        F.col("add_to_cart").cast("int")
    )
    .withColumn(
        "checkout_started",
        F.col("checkout_started").cast("int")
    )
    .withColumn(
        "purchase",
        F.col("purchase").cast("int")
    )
)

# COMMAND ----------

web_silver = (
    web_silver
    .withColumn("session_id", F.trim("session_id"))
    .withColumn("customer_id", F.trim("customer_id"))
    .withColumn("traffic_source", F.trim("traffic_source"))
    .withColumn("device", F.trim("device"))
    .withColumn("country", F.trim("country"))
    .withColumn("landing_page", F.trim("landing_page"))
    .withColumn("order_id", F.trim("order_id"))
)

# COMMAND ----------

web_silver = (
    web_silver
    .dropDuplicates(["session_id"])
    .filter(F.col("session_id").isNotNull())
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

web_silver = (
    web_silver
    .filter(
        F.col("traffic_source").isin(valid_traffic_sources)
    )
    .filter(
        F.col("device").isin(valid_devices)
    )
    .filter(
        F.col("session_timestamp").isNotNull()
    )
    .filter(
        F.col("product_views") >= 0
    )
)

# COMMAND ----------

web_silver = (
    web_silver
    .filter(F.col("add_to_cart").isin([0, 1]))
    .filter(F.col("checkout_started").isin([0, 1]))
    .filter(F.col("purchase").isin([0, 1]))
)

# COMMAND ----------

web_silver = (
    web_silver
    .filter(
        (F.col("add_to_cart") == 0)
        |
        (F.col("product_views") >= 1)
    )
)

# COMMAND ----------

web_silver = (
    web_silver
    .filter(
        (F.col("checkout_started") == 0)
        |
        (F.col("add_to_cart") == 1)
    )
)

# COMMAND ----------

web_silver = (
    web_silver
    .filter(
        (F.col("purchase") == 0)
        |
        (F.col("checkout_started") == 1)
    )
)

# COMMAND ----------

valid_customers = (
    spark.table("silver.customers")
    .select(
        F.col("customer_id")
        .alias("valid_customer_id")
    )
)

# COMMAND ----------

web_silver = (
    web_silver
    .join(
        valid_customers,
        web_silver["customer_id"]
        == valid_customers["valid_customer_id"],
        "left"
    )
)

# COMMAND ----------

web_silver = (
    web_silver
    .filter(
        F.col("customer_id").isNull()
        |
        F.col("valid_customer_id").isNotNull()
    )
    .drop("valid_customer_id")
)

# COMMAND ----------

valid_orders = (
    spark.table("silver.orders")
    .select(
        "order_id",
        F.col("customer_id")
        .alias("order_customer_id")
    )
)

# COMMAND ----------

web_silver = (
    web_silver
    .join(
        valid_orders,
        on="order_id",
        how="left"
    )
)

# COMMAND ----------

web_silver = (
    web_silver
    .filter(
        (
            (F.col("purchase") == 1)
            &
            F.col("order_id").isNotNull()
            &
            F.col("order_customer_id").isNotNull()
            &
            (
                F.col("customer_id")
                == F.col("order_customer_id")
            )
        )
        |
        (
            (F.col("purchase") == 0)
            &
            F.col("order_id").isNull()
        )
    )
)

# COMMAND ----------

web_silver = (
    web_silver
    .drop("order_customer_id")
)

# COMMAND ----------

bronze_count = spark.table(
    "bronze.web_sessions"
).count()

silver_count = web_silver.count()

print("Bronze sessions:", bronze_count)
print("Silver sessions:", silver_count)
print("Removed:", bronze_count - silver_count)

# COMMAND ----------

web_silver.select(
    F.count("*").alias("sessions"),
    F.sum(
        F.when(F.col("product_views") > 0, 1).otherwise(0)
    ).alias("product_views"),
    F.sum("add_to_cart").alias("add_to_cart"),
    F.sum("checkout_started").alias("checkout"),
    F.sum("purchase").alias("purchases")
).show()

# COMMAND ----------

(
    web_silver
    .write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("silver.web_sessions")
)

# COMMAND ----------

display(
    spark.table("silver.web_sessions")
)

# COMMAND ----------

spark.table(
    "silver.web_sessions"
).printSchema()

# COMMAND ----------

marketing_bronze = spark.table("bronze.marketing_campaigns")

marketing_bronze.printSchema()

# COMMAND ----------

marketing_silver = (
    marketing_bronze
    .withColumn(
        "date",
        F.to_date("date")
    )
    .withColumn(
        "impressions",
        F.col("impressions").cast("long")
    )
    .withColumn(
        "clicks",
        F.col("clicks").cast("long")
    )
    .withColumn(
        "spend",
        F.col("spend").cast("decimal(14,2)")
    )
    .withColumn(
        "conversions",
        F.col("conversions").cast("long")
    )
    .withColumn(
        "attributed_revenue",
        F.col("attributed_revenue").cast("decimal(14,2)")
    )
)

# COMMAND ----------

marketing_silver.printSchema()

# COMMAND ----------

marketing_silver = (
    marketing_silver
    .withColumn("campaign_id", F.trim("campaign_id"))
    .withColumn("campaign_name", F.trim("campaign_name"))
    .withColumn("platform", F.trim("platform"))
    .withColumn("country", F.trim("country"))
)

# COMMAND ----------

marketing_silver = (
    marketing_silver
    .dropDuplicates([
        "date",
        "campaign_id",
        "country"
    ])
)

# COMMAND ----------

marketing_silver = (
    marketing_silver
    .filter(F.col("date").isNotNull())
    .filter(F.col("campaign_id").isNotNull())
    .filter(F.col("platform").isNotNull())
    .filter(F.col("country").isNotNull())
)

# COMMAND ----------

valid_platforms = [
    "Meta",
    "Google",
    "TikTok",
    "Email"
]

valid_countries = [
    "Australia",
    "USA",
    "UK",
    "Canada",
    "Germany"
]

# COMMAND ----------

marketing_silver = (
    marketing_silver
    .filter(
        F.col("platform").isin(valid_platforms)
    )
    .filter(
        F.col("country").isin(valid_countries)
    )
)

# COMMAND ----------

marketing_silver = (
    marketing_silver
    .filter(F.col("impressions") >= 0)
    .filter(F.col("clicks") >= 0)
    .filter(F.col("spend") >= 0)
    .filter(F.col("conversions") >= 0)
    .filter(F.col("attributed_revenue") >= 0)
)

# COMMAND ----------

marketing_silver = (
    marketing_silver
    .filter(
        F.col("clicks") <= F.col("impressions")
    )
)

# COMMAND ----------

marketing_silver = (
    marketing_silver
    .filter(
        F.col("conversions") <= F.col("clicks")
    )
)

# COMMAND ----------

marketing_silver.groupBy(
    "date",
    "campaign_id",
    "country"
).count().filter(
    F.col("count") > 1
).show()

# COMMAND ----------

bronze_count = spark.table(
    "bronze.marketing_campaigns"
).count()

silver_count = marketing_silver.count()

print("Bronze marketing rows:", bronze_count)
print("Silver marketing rows:", silver_count)
print("Removed:", bronze_count - silver_count)

# COMMAND ----------

marketing_silver.groupBy(
    "platform"
).agg(
    F.sum("spend").alias("total_spend"),
    F.sum("conversions").alias("total_conversions"),
    F.sum("attributed_revenue").alias("revenue")
).show()

# COMMAND ----------

(
    marketing_silver
    .write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("silver.marketing_campaigns")
)

# COMMAND ----------

display(
    spark.table("silver.marketing_campaigns")
)

# COMMAND ----------

spark.table(
    "silver.marketing_campaigns"
).printSchema()

# COMMAND ----------

inventory_bronze = spark.table("bronze.inventory_snapshot")

inventory_bronze.printSchema()

# COMMAND ----------

inventory_silver = (
    inventory_bronze
    .withColumn(
        "snapshot_date",
        F.to_date("snapshot_date")
    )
    .withColumn(
        "stock_on_hand",
        F.col("stock_on_hand").cast("int")
    )
    .withColumn(
        "stock_in_transit",
        F.col("stock_in_transit").cast("int")
    )
    .withColumn(
        "reorder_point",
        F.col("reorder_point").cast("int")
    )
    .withColumn(
        "supplier_lead_time_days",
        F.col("supplier_lead_time_days").cast("int")
    )
)

# COMMAND ----------

inventory_silver = (
    inventory_silver
    .withColumn(
        "product_id",
        F.trim("product_id")
    )
    .withColumn(
        "warehouse",
        F.trim("warehouse")
    )
)

# COMMAND ----------

inventory_silver = (
    inventory_silver
    .dropDuplicates([
        "snapshot_date",
        "product_id",
        "warehouse"
    ])
)

# COMMAND ----------

inventory_silver = (
    inventory_silver
    .filter(F.col("snapshot_date").isNotNull())
    .filter(F.col("product_id").isNotNull())
    .filter(F.col("warehouse").isNotNull())
)

# COMMAND ----------

valid_warehouses = [
    "Australia",
    "USA",
    "UK",
    "Canada",
    "Europe"
]

# COMMAND ----------

inventory_silver = (
    inventory_silver
    .filter(
        F.col("warehouse").isin(valid_warehouses)
    )
)

# COMMAND ----------

inventory_silver = (
    inventory_silver
    .filter(F.col("stock_on_hand") >= 0)
    .filter(F.col("stock_in_transit") >= 0)
    .filter(F.col("reorder_point") >= 0)
    .filter(F.col("supplier_lead_time_days") > 0)
)

# COMMAND ----------

valid_products = (
    spark.table("silver.products")
    .select(
        "product_id",
        "launch_date"
    )
)

# COMMAND ----------

inventory_silver = (
    inventory_silver
    .join(
        valid_products,
        on="product_id",
        how="inner"
    )
)

# COMMAND ----------

inventory_silver = (
    inventory_silver
    .filter(
        F.col("snapshot_date")
        >= F.col("launch_date")
    )
)

# COMMAND ----------

inventory_silver = (
    inventory_silver
    .drop("launch_date")
)

# COMMAND ----------

inventory_silver = (
    inventory_silver
    .drop("below_reorder_point")
    .withColumn(
        "below_reorder_point",
        F.col("stock_on_hand")
        <= F.col("reorder_point")
    )
)

# COMMAND ----------

inventory_silver.groupBy(
    "snapshot_date",
    "product_id",
    "warehouse"
).count().filter(
    F.col("count") > 1
).show()

# COMMAND ----------

bronze_count = spark.table(
    "bronze.inventory_snapshot"
).count()

silver_count = inventory_silver.count()

print("Bronze inventory rows:", bronze_count)
print("Silver inventory rows:", silver_count)
print("Removed:", bronze_count - silver_count)

# COMMAND ----------

inventory_silver.groupBy(
    "below_reorder_point"
).count().show()

# COMMAND ----------

inventory_silver.groupBy(
    "warehouse"
).agg(
    F.sum("stock_on_hand").alias("stock_on_hand"),
    F.sum("stock_in_transit").alias("stock_in_transit")
).show()

# COMMAND ----------

(
    inventory_silver
    .write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("silver.inventory_snapshot")
)

# COMMAND ----------

display(
    spark.table("silver.inventory_snapshot")
)

# COMMAND ----------

spark.table(
    "silver.inventory_snapshot"
).printSchema()