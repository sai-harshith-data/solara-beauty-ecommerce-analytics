# Databricks notebook source
from pyspark.sql import functions as F

# COMMAND ----------

catalog_name = spark.sql(
    "SELECT current_catalog()"
).first()[0]

print("Catalog:", catalog_name)

# COMMAND ----------

dq_results = []

def record_check(
    check_name,
    condition,
    details=""
):
    status = "PASS" if condition else "FAIL"

    dq_results.append({
        "check_name": check_name,
        "status": status,
        "details": details
    })

    print(
        f"{status}: {check_name}"
    )

# COMMAND ----------

customers = spark.table(
    f"{catalog_name}.silver_incremental.customers"
)

products = spark.table(
    f"{catalog_name}.silver_incremental.products"
)

orders = spark.table(
    f"{catalog_name}.silver_incremental.orders"
)

order_items = spark.table(
    f"{catalog_name}.silver_incremental.order_items"
)

returns = spark.table(
    f"{catalog_name}.silver_incremental.returns"
)

web_sessions = spark.table(
    f"{catalog_name}.silver_incremental.web_sessions"
)

marketing = spark.table(
    f"{catalog_name}.silver_incremental.marketing_campaigns"
)

inventory = spark.table(
    f"{catalog_name}.silver_incremental.inventory_snapshot"
)

# COMMAND ----------

null_customer_ids = (
    customers
    .filter(F.col("customer_id").isNull())
    .count()
)

record_check(
    "customers customer_id has no NULLs",
    null_customer_ids == 0,
    f"NULL IDs: {null_customer_ids}"
)

# COMMAND ----------

null_product_ids = (
    products
    .filter(F.col("product_id").isNull())
    .count()
)

record_check(
    "products product_id has no NULLs",
    null_product_ids == 0,
    f"NULL IDs: {null_product_ids}"
)

# COMMAND ----------

null_order_ids = (
    orders
    .filter(F.col("order_id").isNull())
    .count()
)

record_check(
    "orders order_id has no NULLs",
    null_order_ids == 0,
    f"NULL IDs: {null_order_ids}"
)

# COMMAND ----------

null_item_ids = (
    order_items
    .filter(F.col("order_item_id").isNull())
    .count()
)

record_check(
    "order_items order_item_id has no NULLs",
    null_item_ids == 0,
    f"NULL IDs: {null_item_ids}"
)

# COMMAND ----------

customer_duplicates = (
    customers
    .groupBy("customer_id")
    .count()
    .filter(F.col("count") > 1)
    .count()
)

record_check(
    "customer_id is unique",
    customer_duplicates == 0,
    f"Duplicates: {customer_duplicates}"
)

# COMMAND ----------

product_duplicates = (
    products
    .groupBy("product_id")
    .count()
    .filter(F.col("count") > 1)
    .count()
)

record_check(
    "product_id is unique",
    product_duplicates == 0,
    f"Duplicates: {product_duplicates}"
)

# COMMAND ----------

order_duplicates = (
    orders
    .groupBy("order_id")
    .count()
    .filter(F.col("count") > 1)
    .count()
)

record_check(
    "order_id is unique",
    order_duplicates == 0,
    f"Duplicates: {order_duplicates}"
)

# COMMAND ----------

item_duplicates = (
    order_items
    .groupBy("order_item_id")
    .count()
    .filter(F.col("count") > 1)
    .count()
)

record_check(
    "order_item_id is unique",
    item_duplicates == 0,
    f"Duplicates: {item_duplicates}"
)

# COMMAND ----------

invalid_order_customers = (
    orders
    .select(
        "order_id",
        "customer_id"
    )
    .join(
        customers.select("customer_id"),
        on="customer_id",
        how="left_anti"
    )
    .count()
)

record_check(
    "Every order customer exists",
    invalid_order_customers == 0,
    f"Invalid references: {invalid_order_customers}"
)

# COMMAND ----------

invalid_item_orders = (
    order_items
    .select(
        "order_item_id",
        "order_id"
    )
    .join(
        orders.select("order_id"),
        on="order_id",
        how="left_anti"
    )
    .count()
)

record_check(
    "Every order_item order exists",
    invalid_item_orders == 0,
    f"Invalid references: {invalid_item_orders}"
)

# COMMAND ----------

invalid_item_products = (
    order_items
    .select(
        "order_item_id",
        "product_id"
    )
    .join(
        products.select("product_id"),
        on="product_id",
        how="left_anti"
    )
    .count()
)

record_check(
    "Every order_item product exists",
    invalid_item_products == 0,
    f"Invalid references: {invalid_item_products}"
)

# COMMAND ----------

invalid_line_totals = (
    order_items
    .filter(
        F.abs(
            F.col("line_total")
            - (
                F.col("quantity")
                * F.col("unit_price")
                - F.col("discount_amount")
            )
        ) > 0.01
    )
    .count()
)

record_check(
    "order_items line_total is valid",
    invalid_line_totals == 0,
    f"Invalid rows: {invalid_line_totals}"
)

# COMMAND ----------

invalid_order_totals = (
    orders
    .filter(
        F.abs(
            F.col("total_amount")
            - (
                F.col("subtotal")
                + F.col("shipping_amount")
            )
        ) > 0.01
    )
    .count()
)

record_check(
    "order total equals subtotal + shipping",
    invalid_order_totals == 0,
    f"Invalid rows: {invalid_order_totals}"
)

# COMMAND ----------

dim_customer = spark.table(
    f"{catalog_name}.gold_incremental.dim_customer"
)

dim_product = spark.table(
    f"{catalog_name}.gold_incremental.dim_product"
)

fact_sales = spark.table(
    f"{catalog_name}.gold_incremental.fact_sales"
)

fact_marketing = spark.table(
    f"{catalog_name}.gold_incremental.fact_marketing"
)

fact_web = spark.table(
    f"{catalog_name}.gold_incremental.fact_web_sessions"
)

fact_inventory = spark.table(
    f"{catalog_name}.gold_incremental.fact_inventory"
)

fact_returns = spark.table(
    f"{catalog_name}.gold_incremental.fact_returns"
)

# COMMAND ----------

customer_key_duplicates = (
    dim_customer
    .groupBy("customer_key")
    .count()
    .filter(F.col("count") > 1)
    .count()
)

record_check(
    "dim_customer customer_key is unique",
    customer_key_duplicates == 0,
    f"Duplicates: {customer_key_duplicates}"
)

# COMMAND ----------

customer_business_duplicates = (
    dim_customer
    .groupBy("customer_id")
    .count()
    .filter(F.col("count") > 1)
    .count()
)

record_check(
    "dim_customer customer_id is unique",
    customer_business_duplicates == 0,
    f"Duplicates: {customer_business_duplicates}"
)

# COMMAND ----------

customer_business_duplicates = (
    dim_customer
    .groupBy("customer_id")
    .count()
    .filter(F.col("count") > 1)
    .count()
)

record_check(
    "dim_customer customer_id is unique",
    customer_business_duplicates == 0,
    f"Duplicates: {customer_business_duplicates}"
)

# COMMAND ----------

product_key_duplicates = (
    dim_product
    .groupBy("product_key")
    .count()
    .filter(F.col("count") > 1)
    .count()
)

record_check(
    "dim_product product_key is unique",
    product_key_duplicates == 0,
    f"Duplicates: {product_key_duplicates}"
)

# COMMAND ----------

invalid_fact_customers = (
    fact_sales
    .select("customer_key")
    .join(
        dim_customer.select("customer_key"),
        on="customer_key",
        how="left_anti"
    )
    .count()
)

record_check(
    "fact_sales customer_key exists in dim_customer",
    invalid_fact_customers == 0,
    f"Invalid keys: {invalid_fact_customers}"
)

# COMMAND ----------

invalid_fact_products = (
    fact_sales
    .select("product_key")
    .join(
        dim_product.select("product_key"),
        on="product_key",
        how="left_anti"
    )
    .count()
)

record_check(
    "fact_sales product_key exists in dim_product",
    invalid_fact_products == 0,
    f"Invalid keys: {invalid_fact_products}"
)

# COMMAND ----------

silver_item_count = (
    order_items.count()
)

gold_sales_count = (
    fact_sales.count()
)

record_check(
    "fact_sales row count matches silver order_items",
    silver_item_count == gold_sales_count,
    (
        f"Silver: {silver_item_count}, "
        f"Gold: {gold_sales_count}"
    )
)

# COMMAND ----------

silver_revenue = (
    order_items
    .agg(
        F.sum("line_total")
        .alias("revenue")
    )
    .first()["revenue"]
)

gold_revenue = (
    fact_sales
    .agg(
        F.sum("net_sales")
        .alias("revenue")
    )
    .first()["revenue"]
)

revenue_difference = abs(
    float(silver_revenue)
    - float(gold_revenue)
)

record_check(
    "Gold revenue matches Silver revenue",
    revenue_difference <= 0.01,
    (
        f"Silver: {silver_revenue}, "
        f"Gold: {gold_revenue}"
    )
)

# COMMAND ----------

comparison_tables = [
    "dim_customer",
    "dim_product",
    "dim_date",
    "fact_sales",
    "fact_marketing",
    "fact_web_sessions",
    "fact_inventory",
    "fact_returns"
]

# COMMAND ----------

for table_name in comparison_tables:

    full_count = (
        spark.table(
            f"{catalog_name}.gold.{table_name}"
        )
        .count()
    )

    incremental_count = (
        spark.table(
            f"{catalog_name}."
            f"gold_incremental."
            f"{table_name}"
        )
        .count()
    )

    record_check(
        f"{table_name} full vs incremental row count",
        full_count == incremental_count,
        (
            f"Full: {full_count}, "
            f"Incremental: {incremental_count}"
        )
    )

# COMMAND ----------

dq_df = spark.createDataFrame(
    dq_results
)

display(dq_df)

# COMMAND ----------

failed_checks = [
    check
    for check in dq_results
    if check["status"] == "FAIL"
]

print(
    "Total checks:",
    len(dq_results)
)

print(
    "Failed checks:",
    len(failed_checks)
)

# COMMAND ----------

if failed_checks:

    for check in failed_checks:

        print(
            check["check_name"],
            "→",
            check["details"]
        )

    raise Exception(
        f"Incremental data quality failed: "
        f"{len(failed_checks)} checks failed."
    )

else:

    print(
        "All incremental data quality checks passed."
    )