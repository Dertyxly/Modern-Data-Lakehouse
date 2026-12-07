{{
  config(
    materialized='table',
    database='iceberg',
    schema='gold',
    alias='gld_orders_rolling_metrics',
    properties={
      "format": "'PARQUET'",
      "sorted_by": "ARRAY['order_date', 'currency']"
    }
  )
}}

WITH daily_base AS (
    SELECT
        CAST(created_at AS DATE) AS order_date,
        currency,
        COUNT(DISTINCT order_id) AS orders_count,
        COUNT(DISTINCT user_id) AS unique_buyers,
        ROUND(
            SUM((quantity * unit_price) * (1 - COALESCE(discount_pct, 0) / 100.0)),
            2
        ) AS net_revenue
    FROM {{ ref('slv_orders') }}
    WHERE created_at IS NOT NULL
      AND quantity IS NOT NULL
      AND unit_price IS NOT NULL
      AND status NOT IN ('cancelled', 'refunded')
    GROUP BY
        CAST(created_at AS DATE),
        currency
)

SELECT
    order_date,
    currency,
    orders_count,
    unique_buyers,
    net_revenue,

    -- Вчерашняя выручка и динамика день-к-дню (DoD %)
    LAG(net_revenue) OVER (
        PARTITION BY currency
        ORDER BY order_date
    ) AS prev_day_revenue,

    ROUND(
        (net_revenue - LAG(net_revenue) OVER (PARTITION BY currency ORDER BY order_date))
        / NULLIF(LAG(net_revenue) OVER (PARTITION BY currency ORDER BY order_date), 0) * 100.0,
        2
    ) AS dod_revenue_change_pct,

    -- Скользящая сумма и среднее за последние 7 календарных дней (включая текущий)
    ROUND(
        SUM(net_revenue) OVER (
            PARTITION BY currency
            ORDER BY order_date
            RANGE BETWEEN INTERVAL '6' DAY PRECEDING AND CURRENT ROW
        ),
        2
    ) AS rolling_7d_revenue,

    ROUND(
        AVG(net_revenue) OVER (
            PARTITION BY currency
            ORDER BY order_date
            RANGE BETWEEN INTERVAL '6' DAY PRECEDING AND CURRENT ROW
        ),
        2
    ) AS rolling_7d_avg_revenue,

    -- Накопительная выручка с начала месяца (Month-to-Date)
    ROUND(
        SUM(net_revenue) OVER (
            PARTITION BY currency, DATE_TRUNC('month', order_date)
            ORDER BY order_date
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ),
        2
    ) AS mtd_cumulative_revenue

FROM daily_base
ORDER BY
    order_date DESC,
    currency
