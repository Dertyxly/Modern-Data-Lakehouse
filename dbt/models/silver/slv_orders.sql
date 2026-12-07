{{
  config(
    materialized='incremental',
    database='iceberg',
    schema='silver',
    alias='slv_orders',
    incremental_strategy='merge',
    unique_key='order_id',
    on_schema_change='fail',
    properties={
      "format": "'PARQUET'",
      "partitioning": "ARRAY['month(created_at)']",
      "sorted_by": "ARRAY['order_id', 'updated_at']"
    }
  )
}}

WITH source_data AS (
    SELECT
        TRIM(order_id) AS order_id,
        created_at,
        updated_at,
        LOWER(TRIM(status)) AS status,
        LOWER(TRIM(payment_method)) AS payment_method,
        UPPER(TRIM(currency)) AS currency,
        LOWER(TRIM(product_category)) AS product_category,
        quantity,
        unit_price,
        discount_pct,
        user_id,
        NULLIF(TRIM(user_full_name), '') AS user_full_name,
        LOWER(NULLIF(TRIM(user_email), '')) AS user_email,
        NULLIF(lower(trim(user_country)), '') AS user_country,
        NULLIF(TRIM(user_city), '') AS user_city,
        user_signup_at,
        LOWER(TRIM(user_acquisition_channel)) AS user_acquisition_channel,
        _ingested_at,
        _batch_id
    FROM {{ ref('stg_orders') }}
    WHERE order_id IS NOT NULL
      AND TRIM(order_id) <> ''
    {% if is_incremental() %}
      AND COALESCE(updated_at, created_at) >= (
          SELECT COALESCE(MAX(updated_at), TIMESTAMP '1970-01-01 00:00:00+00:00') - INTERVAL '365' DAY
          FROM {{ this }}
      )
    {% endif %}
),

deduped AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY order_id
            ORDER BY
                updated_at DESC NULLS LAST,
                _ingested_at DESC NULLS LAST
        ) AS rn
    FROM source_data
)

SELECT
    order_id,
    created_at,
    updated_at,
    status,
    payment_method,
    currency,
    product_category,
    quantity,
    unit_price,
    discount_pct,
    user_id,
    user_full_name,
    user_email,
    user_country,
    user_city,
    user_signup_at,
    user_acquisition_channel,
    _ingested_at,
    _batch_id
FROM deduped
WHERE rn = 1
