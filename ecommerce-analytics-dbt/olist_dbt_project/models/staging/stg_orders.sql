-- Staging model for orders table
-- Source: raw.orders
-- Purpose: Clean and standardize order data

SELECT
order_id,
customer_id,
order_status,
order_purchase_timestamp
FROM {{ source('raw','orders') }}