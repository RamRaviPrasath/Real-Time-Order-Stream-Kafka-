
  
    

create or replace transient table ORDERS_STREAM.CLEAN.daily_revenue
    
    
    
    
    

    as (

SELECT 
    order_date,
    count(*) as orders,
    sum(order_total) as revenue
FROM ORDERS_STREAM.CLEAN.fct_orders
group by 1
    )
;


  