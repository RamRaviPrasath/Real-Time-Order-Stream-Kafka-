{{
  config(
    materialized = 'view',
    )
}}

SELECT 
    payload:order_id::number as order_id,
    payload:customer_id::string as customer_id,
    payload:product::string as product,
    payload:quantity::number as quantity,
    payload:amount::float as amount,
    payload:event_time::timestamp as event_time,
    loaded_at
FROM {{ source('order_snowflake', 'ORDERS_RAW') }}
QUALIFY ROW_NUMBER() OVER(PARTITION BY order_id ORDER BY event_time DESC) = 1 