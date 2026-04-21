-- This model calculates the total number of orders and total sales for each customer.
-- It uses the fact table 'fct_order_items' to aggregate sales data at the customer level.
-- Grain:
-- One row per customer.
-- Source Models:
-- fct_order_items
-- Key Columns:
-- customer_id
-- Metrics:
-- total_orders
-- total_sales  

SELECT
customer_id,
COUNT(order_id) total_orders,
SUM(price) total_sales
FROM {{ ref('fct_order_items') }}
GROUP BY customer_id