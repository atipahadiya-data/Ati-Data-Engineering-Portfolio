-- Staging model for reviews table
-- Source: raw.reviews
-- Purpose: Clean and standardize review data

select 
review_id,
order_id,
review_score,
review_comment_message,
review_creation_date
from {{ source('raw','reviews') }}