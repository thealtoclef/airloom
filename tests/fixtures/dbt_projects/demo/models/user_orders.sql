{{ config(alias='customer_orders') }}
select u.user_id, u.name, coalesce(o.orders, 0) as orders
from {{ ref('stg_users') }} u left join {{ ref('int_orders') }} o using (user_id)
