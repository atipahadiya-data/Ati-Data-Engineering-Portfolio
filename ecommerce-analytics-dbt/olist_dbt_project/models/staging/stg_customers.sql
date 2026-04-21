-- Staging model for customers table
-- Source: raw.customers
-- Purpose: Clean and standardize customer data

select 
customer_id,
customer_unique_id,
customer_zip_code_prefix,
customer_city,
customer_state
from {{ source('raw','customers') }}