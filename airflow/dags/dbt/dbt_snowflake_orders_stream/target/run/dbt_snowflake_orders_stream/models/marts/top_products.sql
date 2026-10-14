
  
    

create or replace transient table ORDERS_STREAM.CLEAN.top_products
    
    
    
    
    

    as (

SELECT 
    product,
    sum(quantity) as units,
    sum(order_total) as revenue
FROM ORDERS_STREAM.CLEAN.fct_orders
group by 1
    )
;


  