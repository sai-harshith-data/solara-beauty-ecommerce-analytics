# Databricks notebook source
from pyspark.sql import functions as F

# COMMAND ----------

dq_results = []

# COMMAND ----------

def record_check(check_name, condition, details=""):
    status = "PASS" if condition else "FAIL"

    dq_results.append({
        "check_name": check_name,
        "status": status,
        "details": details
    })

    print(f"{status}: {check_name}")

# COMMAND ----------

customers = spark.table("silver.customers")

null_customer_ids = (
    customers
    .filter(F.col("customer_id").isNull())
    .count()
)

record_check(
    "silver.customers customer_id has no NULLs",
    null_customer_ids == 0,
    f"NULL customer_ids: {null_customer_ids}"
)

# COMMAND ----------

products = spark.table("silver.products")

null_product_ids = (
    products
    .filter(F.col("product_id").isNull())
    .count()
)

record_check(
    "silver.products product_id has no NULLs",
    null_product_ids == 0,
    f"NULL product_ids: {null_product_ids}"
)

# COMMAND ----------

orders = spark.table("silver.orders")

null_order_ids = (
    orders
    .filter(F.col("order_id").isNull())
    .count()
)

record_check(
    "silver.orders order_id has no NULLs",
    null_order_ids == 0,
    f"NULL order_ids: {null_order_ids}"
)

# COMMAND ----------

order_items = spark.table("silver.order_items")

null_order_item_ids = (
    order_items
    .filter(F.col("order_item_id").isNull())
    .count()
)

record_check(
    "silver.order_items order_item_id has no NULLs",
    null_order_item_ids == 0,
    f"NULL order_item_ids: {null_order_item_ids}"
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
    "silver.customers customer_id is unique",
    customer_duplicates == 0,
    f"Duplicate customer_ids: {customer_duplicates}"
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
    "silver.products product_id is unique",
    product_duplicates == 0,
    f"Duplicate product_ids: {product_duplicates}"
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
    "silver.orders order_id is unique",
    order_duplicates == 0,
    f"Duplicate order_ids: {order_duplicates}"
)

# COMMAND ----------

order_item_duplicates = (
    order_items
    .groupBy("order_item_id")
    .count()
    .filter(F.col("count") > 1)
    .count()
)

record_check(
    "silver.order_items order_item_id is unique",
    order_item_duplicates == 0,
    f"Duplicate order_item_ids: {order_item_duplicates}"
)

# COMMAND ----------

invalid_order_customers = (
    orders
    .select("order_id", "customer_id")
    .join(
        customers.select("customer_id"),
        on="customer_id",
        how="left_anti"
    )
)

# COMMAND ----------

invalid_order_customer_count = invalid_order_customers.count()

# COMMAND ----------

record_check(
    "Every order customer_id exists in customers",
    invalid_order_customer_count == 0,
    f"Invalid orders: {invalid_order_customer_count}"
)

# COMMAND ----------

invalid_item_orders = (
    order_items
    .select("order_item_id", "order_id")
    .join(
        orders.select("order_id"),
        on="order_id",
        how="left_anti"
    )
)

# COMMAND ----------

invalid_item_order_count = invalid_item_orders.count()

record_check(
    "Every order_item order_id exists in orders",
    invalid_item_order_count == 0,
    f"Invalid order references: {invalid_item_order_count}"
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
)

# COMMAND ----------

invalid_item_product_count = invalid_item_products.count()

record_check(
    "Every order_item product_id exists in products",
    invalid_item_product_count == 0,
    f"Invalid product references: {invalid_item_product_count}"
)

# COMMAND ----------

silver_item_count = spark.table(
    "silver.order_items"
).count()

gold_sales_count = spark.table(
    "gold.fact_sales"
).count()

# COMMAND ----------

record_check(
    "fact_sales row count matches silver.order_items",
    silver_item_count == gold_sales_count,
    f"Silver: {silver_item_count}, Gold: {gold_sales_count}"
)

# COMMAND ----------

fact_sales = spark.table("gold.fact_sales")

# COMMAND ----------

null_customer_keys = (
    fact_sales
    .filter(F.col("customer_key").isNull())
    .count()
)

record_check(
    "fact_sales has no NULL customer_key",
    null_customer_keys == 0,
    f"NULL customer keys: {null_customer_keys}"
)

# COMMAND ----------

null_product_keys = (
    fact_sales
    .filter(F.col("product_key").isNull())
    .count()
)

record_check(
    "fact_sales has no NULL product_key",
    null_product_keys == 0,
    f"NULL product keys: {null_product_keys}"
)

# COMMAND ----------

null_date_keys = (
    fact_sales
    .filter(F.col("date_key").isNull())
    .count()
)

record_check(
    "fact_sales has no NULL date_key",
    null_date_keys == 0,
    f"NULL date keys: {null_date_keys}"
)

# COMMAND ----------

dq_df = spark.createDataFrame(dq_results)

display(dq_df)

# COMMAND ----------

invalid_line_totals = (
    order_items
    .withColumn(
        "expected_line_total",
        (
            F.col("quantity") * F.col("unit_price")
            - F.col("discount_amount")
        )
    )
    .filter(
        F.abs(
            F.col("line_total") - F.col("expected_line_total")
        ) > 0.01
    )
)

invalid_line_total_count = invalid_line_totals.count()

record_check(
    "order_items line_total calculation is valid",
    invalid_line_total_count == 0,
    f"Invalid rows: {invalid_line_total_count}"
)

# COMMAND ----------

invalid_quantities = (
    order_items
    .filter(F.col("quantity") < 1)
    .count()
)

record_check(
    "order_items quantity is at least 1",
    invalid_quantities == 0,
    f"Invalid quantities: {invalid_quantities}"
)

# COMMAND ----------

invalid_prices = (
    order_items
    .filter(F.col("unit_price") <= 0)
    .count()
)

record_check(
    "order_items unit_price is positive",
    invalid_prices == 0,
    f"Invalid prices: {invalid_prices}"
)

# COMMAND ----------

calculated_subtotals = (
    order_items
    .groupBy("order_id")
    .agg(
        F.sum("line_total").alias("calculated_subtotal")
    )
)

# COMMAND ----------

order_total_check = (
    orders
    .select(
        "order_id",
        "subtotal",
        "shipping_amount",
        "total_amount"
    )
    .join(
        calculated_subtotals,
        on="order_id",
        how="inner"
    )
)

# COMMAND ----------

invalid_subtotals = (
    order_total_check
    .filter(
        F.abs(
            F.col("subtotal")
            - F.col("calculated_subtotal")
        ) > 0.01
    )
    .count()
)

record_check(
    "orders subtotal matches order_items",
    invalid_subtotals == 0,
    f"Invalid subtotals: {invalid_subtotals}"
)

# COMMAND ----------

invalid_order_totals = (
    order_total_check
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
    "orders total_amount equals subtotal + shipping",
    invalid_order_totals == 0,
    f"Invalid totals: {invalid_order_totals}"
)

# COMMAND ----------

invalid_product_prices = (
    products
    .filter(
        (F.col("selling_price") <= 0)
        | (F.col("unit_cost") <= 0)
        | (F.col("unit_cost") >= F.col("selling_price"))
    )
    .count()
)

record_check(
    "products have valid cost and selling price",
    invalid_product_prices == 0,
    f"Invalid products: {invalid_product_prices}"
)

# COMMAND ----------

returns = spark.table("silver.returns")

# COMMAND ----------

invalid_return_orders = (
    returns
    .join(
        orders.select("order_id"),
        on="order_id",
        how="left_anti"
    )
    .count()
)

record_check(
    "Every return order_id exists in orders",
    invalid_return_orders == 0,
    f"Invalid return orders: {invalid_return_orders}"
)

# COMMAND ----------

invalid_return_products = (
    returns
    .join(
        products.select("product_id"),
        on="product_id",
        how="left_anti"
    )
    .count()
)

record_check(
    "Every returned product_id exists in products",
    invalid_return_products == 0,
    f"Invalid return products: {invalid_return_products}"
)

# COMMAND ----------

return_date_check = (
    returns
    .join(
        orders.select(
            "order_id",
            "order_timestamp"
        ),
        on="order_id",
        how="inner"
    )
)

# COMMAND ----------

invalid_return_dates = (
    return_date_check
    .filter(
        F.col("return_date")
        < F.to_date("order_timestamp")
    )
    .count()
)

record_check(
    "return_date is not before order_date",
    invalid_return_dates == 0,
    f"Invalid return dates: {invalid_return_dates}"
)

# COMMAND ----------

web_sessions = spark.table("silver.web_sessions")

# COMMAND ----------

invalid_checkout_sessions = (
    web_sessions
    .filter(
        (F.col("checkout_started") == 1)
        & (F.col("add_to_cart") != 1)
    )
    .count()
)

record_check(
    "checkout requires add_to_cart",
    invalid_checkout_sessions == 0,
    f"Invalid sessions: {invalid_checkout_sessions}"
)

# COMMAND ----------

invalid_purchase_sessions = (
    web_sessions
    .filter(
        (F.col("purchase") == 1)
        & (F.col("checkout_started") != 1)
    )
    .count()
)

record_check(
    "purchase requires checkout",
    invalid_purchase_sessions == 0,
    f"Invalid sessions: {invalid_purchase_sessions}"
)

# COMMAND ----------

inventory = spark.table("silver.inventory_snapshot")

# COMMAND ----------

invalid_inventory = (
    inventory
    .filter(
        (F.col("stock_on_hand") < 0)
        | (F.col("stock_in_transit") < 0)
        | (F.col("reorder_point") < 0)
    )
    .count()
)

record_check(
    "inventory quantities are non-negative",
    invalid_inventory == 0,
    f"Invalid rows: {invalid_inventory}"
)

# COMMAND ----------

invalid_reorder_flags = (
    inventory
    .filter(
        F.col("below_reorder_point")
        != (
            F.col("stock_on_hand")
            <= F.col("reorder_point")
        )
    )
    .count()
)

record_check(
    "below_reorder_point flag is correctly calculated",
    invalid_reorder_flags == 0,
    f"Invalid flags: {invalid_reorder_flags}"
)

# COMMAND ----------

silver_revenue = (
    order_items
    .agg(
        F.sum("line_total").alias("revenue")
    )
    .first()["revenue"]
)

gold_revenue = (
    spark.table("gold.fact_sales")
    .agg(
        F.sum("net_sales").alias("revenue")
    )
    .first()["revenue"]
)

# COMMAND ----------

revenue_difference = abs(
    float(silver_revenue)
    - float(gold_revenue)
)

record_check(
    "Gold revenue matches Silver revenue",
    revenue_difference <= 0.01,
    f"Silver: {silver_revenue}, Gold: {gold_revenue}"
)

# COMMAND ----------

dq_df = spark.createDataFrame(dq_results)

display(dq_df)

# COMMAND ----------

failed_checks = [
    result
    for result in dq_results
    if result["status"] == "FAIL"
]

# COMMAND ----------

print(
    f"Total checks: {len(dq_results)}"
)

print(
    f"Failed checks: {len(failed_checks)}"
)

# COMMAND ----------

if failed_checks:

    for check in failed_checks:
        print(
            check["check_name"],
            check["details"]
        )

    raise Exception(
        f"Data quality failed: "
        f"{len(failed_checks)} checks failed."
    )