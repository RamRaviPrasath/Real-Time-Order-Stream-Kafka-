{{
  config(
    materialized = 'table',
    )
}}

SELECT 
    product,
    sum(quantity) as units,
    sum(order_total) as revenue
FROM {{ ref('fct_orders') }}
group by 1