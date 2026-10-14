
  
    

create or replace transient table ORDERS_STREAM.CLEAN.fct_orders
    
    
    
    
    

    as (

SELECT 
    order_id,
    customer_id, 
    product, 
    quantity, 
    amount,
    cast(event_time as date) as order_date,
    (quantity * amount) as order_total
FROM ORDERS_STREAM.CLEAN.stg_orders
    )
;


  