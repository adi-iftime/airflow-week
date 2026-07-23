{{
  config(
    materialized='table',
    tags=['marts', 'fact']
  )
}}

/*
  Daily sales fact — grain = order_date.
  Joins dimensions so dbt lineage shows:
  stg_orders → dim_products / dim_customers → fct_daily_sales
*/

with orders as (
    select
        o.order_id,
        o.customer_id,
        o.product_name,
        o.category,
        o.quantity,
        o.revenue,
        o.order_date,
        p.product_sk,
        c.customer_id as customer_sk
    from {{ ref('stg_orders') }} o
    left join {{ ref('dim_products') }} p
        on o.product_name = p.product_name
       and o.category = p.category
    left join {{ ref('dim_customers') }} c
        on o.customer_id = c.customer_id
),

daily as (
    select
        order_date,
        count(*) as total_orders,
        sum(revenue) as total_revenue,
        sum(quantity) as total_quantity_sold,
        avg(revenue) as average_order_value
    from orders
    group by 1
)

select
    order_date,
    total_orders,
    total_revenue,
    total_quantity_sold,
    average_order_value
from daily
order by order_date
