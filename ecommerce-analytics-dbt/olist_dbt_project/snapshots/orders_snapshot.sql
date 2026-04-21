-- This is a dbt snapshot file that defines a snapshot called "orders_snapshot".
-- The snapshot captures the state of the "stg_orders" model at a specific point in time.
-- The snapshot uses a timestamp strategy to track changes to the data based on the "order_purchase_timestamp" column.
-- The unique key for the snapshot is a combination of "order_id" and "customer_id" to ensure that each row is uniquely identifiable.
-- The snapshot will be stored in the "snapshots" schema and will invalidate hard deletes to maintain historical accuracy.  



{% snapshot orders_snapshot %}

{{config(
    target_schema='snapshots',
    unique_key=['order_id', 'customer_id',],
    strategy='timestamp',
    updated_at='order_purchase_timestamp',
    invalidate_hard_deletes=True
)}}


SELECT
{{dbt_utils.generate_surrogate_key(['order_id', 'customer_id'])}} AS row_key,
order_id,
customer_id,
order_status,
order_purchase_timestamp,
FROM {{ ref('stg_orders') }}
LIMIT 100

{% endsnapshot %}

-- surrogate key means we are creating a unique key for each row by combining 
-- user_id, movie_id and tag columns

-- this is useful because it allows to track changes to the data over time
-- by adding surrogate key, w can ensure that each row in the snapshot is uniquely identifiable

-- run this dbt snapshot : dbt snapshot