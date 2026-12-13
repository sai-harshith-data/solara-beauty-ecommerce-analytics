# Databricks notebook source
# MAGIC %sql
# MAGIC CREATE OR REPLACE VIEW gold.v_sales_enriched AS
# MAGIC
# MAGIC SELECT
# MAGIC     f.order_item_id,
# MAGIC     f.order_id,
# MAGIC     f.date_key,
# MAGIC     d.date,
# MAGIC     d.year,
# MAGIC     d.quarter,
# MAGIC     d.month_number,
# MAGIC     d.month_name,
# MAGIC
# MAGIC     f.customer_key,
# MAGIC     c.customer_id,
# MAGIC     c.country AS customer_country,
# MAGIC     c.state,
# MAGIC     c.age_group,
# MAGIC     c.acquisition_channel,
# MAGIC
# MAGIC     f.product_key,
# MAGIC     p.product_id,
# MAGIC     p.product_name,
# MAGIC     p.category,
# MAGIC
# MAGIC     f.sales_channel,
# MAGIC     f.country AS order_country,
# MAGIC     f.order_status,
# MAGIC
# MAGIC     f.quantity,
# MAGIC     f.unit_price,
# MAGIC     f.discount_amount,
# MAGIC     f.net_sales,
# MAGIC     f.cost_amount,
# MAGIC     f.gross_profit
# MAGIC
# MAGIC FROM gold.fact_sales f
# MAGIC
# MAGIC INNER JOIN gold.dim_date d
# MAGIC     ON f.date_key = d.date_key
# MAGIC
# MAGIC INNER JOIN gold.dim_customer c
# MAGIC     ON f.customer_key = c.customer_key
# MAGIC
# MAGIC INNER JOIN gold.dim_product p
# MAGIC     ON f.product_key = p.product_key;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM gold.v_sales_enriched
# MAGIC LIMIT 20;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(DISTINCT order_id) AS total_orders,
# MAGIC
# MAGIC     COUNT(DISTINCT customer_id) AS purchasing_customers,
# MAGIC
# MAGIC     SUM(quantity) AS units_sold,
# MAGIC
# MAGIC     ROUND(SUM(net_sales), 2) AS total_revenue,
# MAGIC
# MAGIC     ROUND(SUM(gross_profit), 2) AS gross_profit,
# MAGIC
# MAGIC     ROUND(
# MAGIC         SUM(gross_profit) / NULLIF(SUM(net_sales), 0) * 100,
# MAGIC         2
# MAGIC     ) AS gross_margin_pct,
# MAGIC
# MAGIC     ROUND(
# MAGIC         SUM(net_sales) / NULLIF(COUNT(DISTINCT order_id), 0),
# MAGIC         2
# MAGIC     ) AS average_order_value
# MAGIC
# MAGIC FROM gold.v_sales_enriched
# MAGIC
# MAGIC WHERE order_status = 'Completed';

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     year,
# MAGIC     month_number,
# MAGIC     month_name,
# MAGIC
# MAGIC     COUNT(DISTINCT order_id) AS orders,
# MAGIC
# MAGIC     ROUND(SUM(net_sales), 2) AS revenue,
# MAGIC
# MAGIC     ROUND(SUM(gross_profit), 2) AS gross_profit
# MAGIC
# MAGIC FROM gold.v_sales_enriched
# MAGIC
# MAGIC WHERE order_status = 'Completed'
# MAGIC
# MAGIC GROUP BY
# MAGIC     year,
# MAGIC     month_number,
# MAGIC     month_name
# MAGIC
# MAGIC ORDER BY
# MAGIC     year,
# MAGIC     month_number;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     category,
# MAGIC
# MAGIC     SUM(quantity) AS units_sold,
# MAGIC
# MAGIC     COUNT(DISTINCT order_id) AS orders,
# MAGIC
# MAGIC     ROUND(SUM(net_sales), 2) AS revenue,
# MAGIC
# MAGIC     ROUND(SUM(gross_profit), 2) AS gross_profit,
# MAGIC
# MAGIC     ROUND(
# MAGIC         SUM(gross_profit) / NULLIF(SUM(net_sales), 0) * 100,
# MAGIC         2
# MAGIC     ) AS gross_margin_pct
# MAGIC
# MAGIC FROM gold.v_sales_enriched
# MAGIC
# MAGIC WHERE order_status = 'Completed'
# MAGIC
# MAGIC GROUP BY category
# MAGIC
# MAGIC ORDER BY revenue DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     product_name,
# MAGIC     category,
# MAGIC
# MAGIC     SUM(quantity) AS units_sold,
# MAGIC
# MAGIC     ROUND(SUM(net_sales), 2) AS revenue,
# MAGIC
# MAGIC     ROUND(SUM(gross_profit), 2) AS gross_profit
# MAGIC
# MAGIC FROM gold.v_sales_enriched
# MAGIC
# MAGIC WHERE order_status = 'Completed'
# MAGIC
# MAGIC GROUP BY
# MAGIC     product_name,
# MAGIC     category
# MAGIC
# MAGIC ORDER BY revenue DESC
# MAGIC
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     sales_channel,
# MAGIC
# MAGIC     COUNT(DISTINCT order_id) AS orders,
# MAGIC
# MAGIC     ROUND(SUM(net_sales), 2) AS revenue,
# MAGIC
# MAGIC     ROUND(
# MAGIC         SUM(net_sales)
# MAGIC         / NULLIF(COUNT(DISTINCT order_id), 0),
# MAGIC         2
# MAGIC     ) AS average_order_value,
# MAGIC
# MAGIC     ROUND(SUM(gross_profit), 2) AS gross_profit
# MAGIC
# MAGIC FROM gold.v_sales_enriched
# MAGIC
# MAGIC WHERE order_status = 'Completed'
# MAGIC
# MAGIC GROUP BY sales_channel
# MAGIC
# MAGIC ORDER BY revenue DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     order_country,
# MAGIC
# MAGIC     COUNT(DISTINCT order_id) AS orders,
# MAGIC
# MAGIC     COUNT(DISTINCT customer_id) AS customers,
# MAGIC
# MAGIC     SUM(quantity) AS units_sold,
# MAGIC
# MAGIC     ROUND(SUM(net_sales), 2) AS revenue,
# MAGIC
# MAGIC     ROUND(SUM(gross_profit), 2) AS gross_profit
# MAGIC
# MAGIC FROM gold.v_sales_enriched
# MAGIC
# MAGIC WHERE order_status = 'Completed'
# MAGIC
# MAGIC GROUP BY order_country
# MAGIC
# MAGIC ORDER BY revenue DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     acquisition_channel,
# MAGIC
# MAGIC     COUNT(DISTINCT customer_id) AS customers,
# MAGIC
# MAGIC     COUNT(DISTINCT order_id) AS orders,
# MAGIC
# MAGIC     ROUND(SUM(net_sales), 2) AS revenue,
# MAGIC
# MAGIC     ROUND(
# MAGIC         SUM(net_sales)
# MAGIC         / NULLIF(COUNT(DISTINCT customer_id), 0),
# MAGIC         2
# MAGIC     ) AS revenue_per_customer
# MAGIC
# MAGIC FROM gold.v_sales_enriched
# MAGIC
# MAGIC WHERE order_status = 'Completed'
# MAGIC
# MAGIC GROUP BY acquisition_channel
# MAGIC
# MAGIC ORDER BY revenue DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH customer_orders AS (
# MAGIC
# MAGIC     SELECT
# MAGIC         customer_id,
# MAGIC         COUNT(DISTINCT order_id) AS order_count
# MAGIC
# MAGIC     FROM gold.v_sales_enriched
# MAGIC
# MAGIC     WHERE order_status = 'Completed'
# MAGIC
# MAGIC     GROUP BY customer_id
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     COUNT(*) AS purchasing_customers,
# MAGIC
# MAGIC     SUM(
# MAGIC         CASE
# MAGIC             WHEN order_count > 1 THEN 1
# MAGIC             ELSE 0
# MAGIC         END
# MAGIC     ) AS repeat_customers,
# MAGIC
# MAGIC     ROUND(
# MAGIC         100.0 *
# MAGIC         SUM(
# MAGIC             CASE
# MAGIC                 WHEN order_count > 1 THEN 1
# MAGIC                 ELSE 0
# MAGIC             END
# MAGIC         )
# MAGIC         / NULLIF(COUNT(*), 0),
# MAGIC         2
# MAGIC     ) AS repeat_customer_rate_pct
# MAGIC
# MAGIC FROM customer_orders;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     customer_id,
# MAGIC
# MAGIC     COUNT(DISTINCT order_id) AS total_orders,
# MAGIC
# MAGIC     SUM(quantity) AS units_purchased,
# MAGIC
# MAGIC     ROUND(SUM(net_sales), 2) AS customer_revenue,
# MAGIC
# MAGIC     ROUND(SUM(gross_profit), 2) AS customer_gross_profit,
# MAGIC
# MAGIC     ROUND(
# MAGIC         SUM(net_sales)
# MAGIC         / NULLIF(COUNT(DISTINCT order_id), 0),
# MAGIC         2
# MAGIC     ) AS average_order_value
# MAGIC
# MAGIC FROM gold.v_sales_enriched
# MAGIC
# MAGIC WHERE order_status = 'Completed'
# MAGIC
# MAGIC GROUP BY customer_id
# MAGIC
# MAGIC ORDER BY customer_revenue DESC
# MAGIC
# MAGIC LIMIT 20;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     SUM(return_quantity) AS units_returned,
# MAGIC     ROUND(SUM(refund_amount), 2) AS total_refunds,
# MAGIC     ROUND(SUM(returned_cost_amount), 2) AS returned_product_cost
# MAGIC
# MAGIC FROM gold.fact_returns;

# COMMAND ----------

# MAGIC %sql
# MAGIC  WITH sales AS (
# MAGIC
# MAGIC     SELECT
# MAGIC         product_key,
# MAGIC         SUM(quantity) AS units_sold
# MAGIC
# MAGIC     FROM gold.fact_sales
# MAGIC
# MAGIC     WHERE order_status IN ('Completed', 'Refunded')
# MAGIC
# MAGIC     GROUP BY product_key
# MAGIC ),
# MAGIC
# MAGIC returns AS (
# MAGIC
# MAGIC     SELECT
# MAGIC         product_key,
# MAGIC         SUM(return_quantity) AS units_returned,
# MAGIC         SUM(refund_amount) AS refund_amount
# MAGIC
# MAGIC     FROM gold.fact_returns
# MAGIC
# MAGIC     GROUP BY product_key
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     p.product_name,
# MAGIC     p.category,
# MAGIC
# MAGIC     s.units_sold,
# MAGIC
# MAGIC     COALESCE(r.units_returned, 0) AS units_returned,
# MAGIC
# MAGIC     ROUND(
# MAGIC         100.0 * COALESCE(r.units_returned, 0)
# MAGIC         / NULLIF(s.units_sold, 0),
# MAGIC         2
# MAGIC     ) AS return_rate_pct,
# MAGIC
# MAGIC     ROUND(
# MAGIC         COALESCE(r.refund_amount, 0),
# MAGIC         2
# MAGIC     ) AS refund_amount
# MAGIC
# MAGIC FROM sales s
# MAGIC
# MAGIC INNER JOIN gold.dim_product p
# MAGIC     ON s.product_key = p.product_key
# MAGIC
# MAGIC LEFT JOIN returns r
# MAGIC     ON s.product_key = r.product_key
# MAGIC
# MAGIC ORDER BY return_rate_pct DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     return_reason,
# MAGIC
# MAGIC     COUNT(*) AS return_records,
# MAGIC
# MAGIC     SUM(return_quantity) AS units_returned,
# MAGIC
# MAGIC     ROUND(SUM(refund_amount), 2) AS refund_amount
# MAGIC
# MAGIC FROM gold.fact_returns
# MAGIC
# MAGIC GROUP BY return_reason
# MAGIC
# MAGIC ORDER BY units_returned DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     platform,
# MAGIC
# MAGIC     SUM(impressions) AS impressions,
# MAGIC     SUM(clicks) AS clicks,
# MAGIC     SUM(conversions) AS conversions,
# MAGIC
# MAGIC     ROUND(SUM(spend), 2) AS spend,
# MAGIC
# MAGIC     ROUND(
# MAGIC         SUM(attributed_revenue),
# MAGIC         2
# MAGIC     ) AS attributed_revenue,
# MAGIC
# MAGIC     ROUND(
# MAGIC         100.0 * SUM(clicks)
# MAGIC         / NULLIF(SUM(impressions), 0),
# MAGIC         2
# MAGIC     ) AS ctr_pct,
# MAGIC
# MAGIC     ROUND(
# MAGIC         SUM(spend)
# MAGIC         / NULLIF(SUM(clicks), 0),
# MAGIC         2
# MAGIC     ) AS cpc,
# MAGIC
# MAGIC     ROUND(
# MAGIC         100.0 * SUM(conversions)
# MAGIC         / NULLIF(SUM(clicks), 0),
# MAGIC         2
# MAGIC     ) AS conversion_rate_pct,
# MAGIC
# MAGIC     ROUND(
# MAGIC         SUM(attributed_revenue)
# MAGIC         / NULLIF(SUM(spend), 0),
# MAGIC         2
# MAGIC     ) AS roas
# MAGIC
# MAGIC FROM gold.fact_marketing
# MAGIC
# MAGIC GROUP BY platform
# MAGIC
# MAGIC ORDER BY roas DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     campaign_name,
# MAGIC     platform,
# MAGIC
# MAGIC     ROUND(SUM(spend), 2) AS spend,
# MAGIC     SUM(conversions) AS conversions,
# MAGIC     ROUND(SUM(attributed_revenue), 2) AS revenue,
# MAGIC
# MAGIC     ROUND(
# MAGIC         SUM(attributed_revenue)
# MAGIC         / NULLIF(SUM(spend), 0),
# MAGIC         2
# MAGIC     ) AS roas
# MAGIC
# MAGIC FROM gold.fact_marketing
# MAGIC
# MAGIC GROUP BY
# MAGIC     campaign_name,
# MAGIC     platform
# MAGIC
# MAGIC HAVING SUM(spend) > 0
# MAGIC
# MAGIC ORDER BY roas DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS sessions,
# MAGIC
# MAGIC     SUM(
# MAGIC         CASE
# MAGIC             WHEN product_views > 0 THEN 1
# MAGIC             ELSE 0
# MAGIC         END
# MAGIC     ) AS product_view_sessions,
# MAGIC
# MAGIC     SUM(add_to_cart) AS add_to_cart_sessions,
# MAGIC
# MAGIC     SUM(checkout_started) AS checkout_sessions,
# MAGIC
# MAGIC     SUM(purchase) AS purchases,
# MAGIC
# MAGIC     ROUND(
# MAGIC         100.0 * SUM(add_to_cart)
# MAGIC         / NULLIF(COUNT(*), 0),
# MAGIC         2
# MAGIC     ) AS add_to_cart_rate_pct,
# MAGIC
# MAGIC     ROUND(
# MAGIC         100.0 * SUM(checkout_started)
# MAGIC         / NULLIF(COUNT(*), 0),
# MAGIC         2
# MAGIC     ) AS checkout_rate_pct,
# MAGIC
# MAGIC     ROUND(
# MAGIC         100.0 * SUM(purchase)
# MAGIC         / NULLIF(COUNT(*), 0),
# MAGIC         2
# MAGIC     ) AS conversion_rate_pct
# MAGIC
# MAGIC FROM gold.fact_web_sessions;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     traffic_source,
# MAGIC
# MAGIC     COUNT(*) AS sessions,
# MAGIC
# MAGIC     SUM(purchase) AS purchases,
# MAGIC
# MAGIC     ROUND(
# MAGIC         100.0 * SUM(purchase)
# MAGIC         / NULLIF(COUNT(*), 0),
# MAGIC         2
# MAGIC     ) AS conversion_rate_pct
# MAGIC
# MAGIC FROM gold.fact_web_sessions
# MAGIC
# MAGIC GROUP BY traffic_source
# MAGIC
# MAGIC ORDER BY conversion_rate_pct DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     SUM(add_to_cart) AS add_to_cart_sessions,
# MAGIC
# MAGIC     SUM(
# MAGIC         CASE
# MAGIC             WHEN add_to_cart = 1
# MAGIC              AND purchase = 0
# MAGIC             THEN 1
# MAGIC             ELSE 0
# MAGIC         END
# MAGIC     ) AS abandoned_cart_sessions,
# MAGIC
# MAGIC     ROUND(
# MAGIC         100.0 *
# MAGIC         SUM(
# MAGIC             CASE
# MAGIC                 WHEN add_to_cart = 1
# MAGIC                  AND purchase = 0
# MAGIC                 THEN 1
# MAGIC                 ELSE 0
# MAGIC             END
# MAGIC         )
# MAGIC         / NULLIF(SUM(add_to_cart), 0),
# MAGIC         2
# MAGIC     ) AS cart_abandonment_rate_pct
# MAGIC
# MAGIC FROM gold.fact_web_sessions;

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH latest_date AS (
# MAGIC
# MAGIC     SELECT MAX(date_key) AS max_date_key
# MAGIC     FROM gold.fact_inventory
# MAGIC
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     i.warehouse,
# MAGIC
# MAGIC     COUNT(DISTINCT i.product_key) AS products,
# MAGIC
# MAGIC     SUM(i.stock_on_hand) AS stock_on_hand,
# MAGIC
# MAGIC     SUM(i.stock_in_transit) AS stock_in_transit,
# MAGIC
# MAGIC     SUM(
# MAGIC         CASE
# MAGIC             WHEN i.below_reorder_point = TRUE
# MAGIC             THEN 1
# MAGIC             ELSE 0
# MAGIC         END
# MAGIC     ) AS products_below_reorder,
# MAGIC
# MAGIC     SUM(
# MAGIC         GREATEST(
# MAGIC             i.reorder_point - i.stock_on_hand,
# MAGIC             0
# MAGIC         )
# MAGIC     ) AS units_below_reorder
# MAGIC
# MAGIC FROM gold.fact_inventory i
# MAGIC
# MAGIC INNER JOIN latest_date d
# MAGIC     ON i.date_key = d.max_date_key
# MAGIC
# MAGIC GROUP BY i.warehouse
# MAGIC
# MAGIC ORDER BY products_below_reorder DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC  WITH latest_date AS (
# MAGIC
# MAGIC     SELECT MAX(date_key) AS max_date_key
# MAGIC     FROM gold.fact_inventory
# MAGIC
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     p.product_name,
# MAGIC     p.category,
# MAGIC     i.warehouse,
# MAGIC
# MAGIC     i.stock_on_hand,
# MAGIC     i.stock_in_transit,
# MAGIC     i.reorder_point,
# MAGIC     i.supplier_lead_time_days,
# MAGIC
# MAGIC     GREATEST(
# MAGIC         i.reorder_point - i.stock_on_hand,
# MAGIC         0
# MAGIC     ) AS reorder_shortfall
# MAGIC
# MAGIC FROM gold.fact_inventory i
# MAGIC
# MAGIC INNER JOIN latest_date d
# MAGIC     ON i.date_key = d.max_date_key
# MAGIC
# MAGIC INNER JOIN gold.dim_product p
# MAGIC     ON i.product_key = p.product_key
# MAGIC
# MAGIC WHERE i.below_reorder_point = TRUE
# MAGIC
# MAGIC ORDER BY reorder_shortfall DESC;