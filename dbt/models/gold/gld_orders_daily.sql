{{
  config(
    materialized='table',
    database='iceberg',
    schema='gold',
    alias='gld_orders_daily',
    properties={
      "format": "'PARQUET'",
      "sorted_by": "ARRAY['order_date', 'currency']"
    }
  )
}}

WITH orders_enriched AS (
    SELECT
        CAST(created_at AS DATE) AS order_date,
        status,
        currency,
        product_category,
        user_country,
        user_acquisition_channel,
        order_id,
        user_id,
        quantity,
        unit_price,
        COALESCE(discount_pct, 0) AS discount_pct,
        (quantity * unit_price) AS gross_amount,
        (quantity * unit_price) * (1 - COALESCE(discount_pct, 0) / 100.0) AS net_amount
    FROM {{ ref('slv_orders') }}
    WHERE created_at IS NOT NULL
      AND quantity IS NOT NULL
      AND unit_price IS NOT NULL
)

SELECT
    order_date,
    status,
    currency,
    product_category,
    COALESCE(user_country, 'unknown') AS user_country,
    COALESCE(user_acquisition_channel, 'unknown') AS user_acquisition_channel,
    COUNT(DISTINCT order_id) AS orders_count,
    COUNT(DISTINCT user_id) AS unique_buyers_count,
    SUM(quantity) AS total_units,
    ROUND(SUM(gross_amount), 2) AS gross_revenue,
    ROUND(SUM(net_amount), 2) AS net_revenue,
    ROUND(SUM(net_amount) / NULLIF(COUNT(DISTINCT order_id), 0), 2) AS avg_order_value
FROM orders_enriched
GROUP BY
    order_date,
    status,
    currency,
    product_category,
    user_country,
    user_acquisition_channel
