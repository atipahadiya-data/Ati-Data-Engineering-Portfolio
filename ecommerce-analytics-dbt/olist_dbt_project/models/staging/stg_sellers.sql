-- Staging model for sellers table
-- Source: raw.sellers
-- Purpose: Clean and standardize seller data

select 
seller_id,
seller_zip_code_prefix,
seller_city,
seller_state
from {{ source('raw','sellers') }}