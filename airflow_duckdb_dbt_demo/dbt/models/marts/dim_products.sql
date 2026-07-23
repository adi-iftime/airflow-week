{{
  config(
    materialized='table',
    tags=['marts', 'dimension']
  )
}}

/*
  Product dimension — one row per product_name + category.
*/

select
    md5(product_name || '|' || category) as product_sk,
    product_name,
    category,
    count(*) as lifetime_orders,
    sum(quantity) as lifetime_quantity,
    sum(revenue) as lifetime_revenue
from {{ ref('stg_orders') }}
group by 1, 2, 3
