select id as order_id, user_id, created_at from {{ source('raw', 'orders') }}
