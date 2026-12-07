{{
  config(
    materialized='table',
    database='iceberg',
    schema='gold',
    alias='gld_user_cohorts',
    properties={
      "format": "'PARQUET'",
      "sorted_by": "ARRAY['cohort_month', 'months_since_signup', 'currency']"
    }
  )
}}

WITH valid_orders AS (
    SELECT
        user_id,
        order_id,
        CAST(DATE_TRUNC('month', user_signup_at) AS DATE) AS cohort_month,
        CAST(DATE_TRUNC('month', created_at) AS DATE) AS order_month,
        COALESCE(user_acquisition_channel, 'unknown') AS acquisition_channel,
        currency,
        (quantity * unit_price) * (1 - COALESCE(discount_pct, 0) / 100.0) AS net_amount
    FROM {{ ref('slv_orders') }}
    WHERE user_id IS NOT NULL
      AND user_signup_at IS NOT NULL
      AND created_at IS NOT NULL
      AND created_at >= user_signup_at
      AND quantity IS NOT NULL
      AND unit_price IS NOT NULL
      AND status NOT IN ('cancelled', 'refunded')
),

cohort_sizes AS (
    SELECT
        cohort_month,
        acquisition_channel,
        currency,
        COUNT(DISTINCT user_id) AS cohort_size
    FROM valid_orders
    GROUP BY
        cohort_month,
        acquisition_channel,
        currency
),

cohort_activity AS (
    SELECT
        cohort_month,
        acquisition_channel,
        currency,
        DATE_DIFF('month', cohort_month, order_month) AS months_since_signup,
        COUNT(DISTINCT user_id) AS active_users,
        COUNT(DISTINCT order_id) AS orders_count,
        ROUND(SUM(net_amount), 2) AS cohort_revenue
    FROM valid_orders
    GROUP BY
        cohort_month,
        acquisition_channel,
        currency,
        DATE_DIFF('month', cohort_month, order_month)
)

SELECT
    a.cohort_month,
    a.acquisition_channel,
    a.currency,
    s.cohort_size,
    a.months_since_signup,
    a.active_users,
    ROUND(
        CAST(a.active_users AS DOUBLE) / NULLIF(s.cohort_size, 0) * 100.0,
        2
    ) AS retention_rate_pct,
    a.orders_count,
    a.cohort_revenue,
    ROUND(
        a.cohort_revenue / NULLIF(s.cohort_size, 0),
        2
    ) AS revenue_per_cohort_user
FROM cohort_activity a
INNER JOIN cohort_sizes s
    ON a.cohort_month = s.cohort_month
   AND a.acquisition_channel = s.acquisition_channel
   AND a.currency = s.currency
