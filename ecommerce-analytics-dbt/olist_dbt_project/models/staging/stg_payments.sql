-- Staging model for payments table
-- Source: raw.payments
-- Purpose: Clean and standardize payment data


select 
payment_sequential,
payment_type,
payment_installments,
payment_value
from {{ source('raw','payments') }}