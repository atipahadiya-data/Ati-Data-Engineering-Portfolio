-- Dimensional model for products
-- Source: stg_products
-- Purpose: Create a dimension table for products with unique records

SELECT
product_id,
product_category_name
FROM {{ ref('stg_products') }}