-- Dimensional model for sellers
-- Source: stg_sellers
-- Purpose: Create a dimension table for sellers with unique records

SELECT
seller_id,
seller_city,
seller_state
FROM {{ ref('stg_sellers') }}