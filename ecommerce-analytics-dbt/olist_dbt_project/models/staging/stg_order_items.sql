-- Staging model for order_items table
-- Source: raw.order_items
-- Purpose: Clean and standardize order item data

select 
order_id,
product_id,
seller_id,
freight_value,
price
from {{ source('raw','order_items') }}