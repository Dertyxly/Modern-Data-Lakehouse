{{
  config(
    materialized='table',
    database='iceberg',
    schema='staging',
    alias='stg_orders'
  )
}}

WITH parsed AS (
    SELECT
        json_parse(raw_payload) AS payload,
        _ingested_at,
        _batch_id
    FROM {{ source('bronze', 'br_orders') }}
    WHERE raw_payload IS NOT NULL
)

SELECT
    CAST(json_extract_scalar(payload, '$.order_id') AS VARCHAR) AS order_id,
    CAST(from_iso8601_timestamp(json_extract_scalar(payload, '$.created_at')) AS TIMESTAMP(6) WITH TIME ZONE) AS created_at,
    CAST(from_iso8601_timestamp(json_extract_scalar(payload, '$.updated_at')) AS TIMESTAMP(6) WITH TIME ZONE) AS updated_at,
    CAST(json_extract_scalar(payload, '$.status') AS VARCHAR) AS status,
    CAST(json_extract_scalar(payload, '$.payment_method') AS VARCHAR) AS payment_method,
    CAST(json_extract_scalar(payload, '$.currency') AS VARCHAR) AS currency,
    CAST(json_extract_scalar(payload, '$.product_category') AS VARCHAR) AS product_category,
    CAST(json_extract_scalar(payload, '$.quantity') AS BIGINT) AS quantity,
    CAST(json_extract_scalar(payload, '$.unit_price') AS DOUBLE) AS unit_price,
    CAST(json_extract_scalar(payload, '$.discount_pct') AS BIGINT) AS discount_pct,

    CAST(json_extract_scalar(payload, '$.user.user_id') AS BIGINT) AS user_id,
    CAST(json_extract_scalar(payload, '$.user.full_name') AS VARCHAR) AS user_full_name,
    CAST(json_extract_scalar(payload, '$.user.email') AS VARCHAR) AS user_email,
    CAST(json_extract_scalar(payload, '$.user.country') AS VARCHAR) AS user_country,
    CAST(json_extract_scalar(payload, '$.user.city') AS VARCHAR) AS user_city,
    CAST(from_iso8601_timestamp(json_extract_scalar(payload, '$.user.signup_at')) AS TIMESTAMP(6) WITH TIME ZONE) AS user_signup_at,
    CAST(json_extract_scalar(payload, '$.user.acquisition_channel') AS VARCHAR) AS user_acquisition_channel,

    _ingested_at,
    _batch_id
FROM parsed
