select id as user_id, name from {{ source('raw', 'users') }}
