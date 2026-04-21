-- Dimensional model for customers
-- Source: stg_customers
-- Purpose: Create a dimension table for customers with unique records

SELECT DISTINCT
customer_id,
customer_unique_id,
customer_city,
customer_state
FROM {{ ref('stg_customers') }}