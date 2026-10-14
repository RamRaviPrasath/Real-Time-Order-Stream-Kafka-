{{
  config(
    materialized = 'table',
    )
}}

SELECT 
    order_date,
    count(*) as orders,
    sum(order_total) as revenue
FROM {{ ref('fct_orders') }}
group by 1