{{
  config(
    materialized='table',
    tags=['marts', 'dimension']
  )
}}

/*
  Customer dimension — one row per customer_id.
*/

select
    customer_id,
    count(*) as lifetime_orders,
    sum(quantity) as lifetime_quantity,
    sum(revenue) as lifetime_revenue,
    min(order_date) as first_order_date,
    max(order_date) as last_order_date
from {{ ref('stg_orders') }}
group by 1
