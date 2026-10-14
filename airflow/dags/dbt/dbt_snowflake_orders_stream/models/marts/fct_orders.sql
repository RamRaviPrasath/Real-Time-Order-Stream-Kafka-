{{
  config(
    materialized = 'table',
    unique_key = "order_id"
    )
}}

SELECT 
    order_id,
    customer_id, 
    product, 
    quantity, 
    amount,
    cast(event_time as date) as order_date,
    (quantity * amount) as order_total
FROM {{ ref('stg_orders') }}