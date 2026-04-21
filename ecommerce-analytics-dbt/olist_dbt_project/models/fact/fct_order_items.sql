-- Model: fct_order_items
-- Description:
-- This model creates the fact table for order item transactions.
-- It joins staged order item data with staged order data to combine
-- item-level details with order-level attributes.
--
-- Grain:
-- One row per order item within an order.
--
-- Source Models:
-- stg_order_items
-- stg_orders
--
-- Key Columns:
-- order_id
-- product_id
-- seller_id
--
-- Metrics:
-- price
-- freight_value
--
-- This fact table supports downstream analytics such as
-- sales analysis, customer purchasing behavior, and revenue reporting.

SELECT
oi.order_id,
oi.product_id,
oi.seller_id,
oi.price,
oi.freight_value,
o.customer_id,
o.order_purchase_timestamp
FROM {{ ref('stg_order_items') }} oi
JOIN {{ ref('stg_orders') }} o
ON oi.order_id = o.order_id