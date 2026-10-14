

SELECT 
    product,
    sum(quantity) as units,
    sum(order_total) as revenue
FROM ORDERS_STREAM.CLEAN.fct_orders
group by 1