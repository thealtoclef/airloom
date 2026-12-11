{{ config(materialized='ephemeral') }}
select user_id, count(*) as orders from {{ ref('stg_orders') }} group by user_id
