{{
  config(
    materialized='view',
    tags=['staging', 'orders']
  )
}}

/*
  Clean Bronze orders into a typed staging view.
  Invalid rows are filtered here — not in Airflow.
*/

with source as (
    select * from {{ source('bronze', 'orders_raw') }}
),

typed as (
    select
        try_cast(order_id as integer) as order_id,
        cast(customer_id as varchar) as customer_id,
        cast(product as varchar) as product_name,
        cast(category as varchar) as category,
        try_cast(quantity as integer) as quantity,
        try_cast(unit_price as double) as unit_price,
        lower(trim(cast(status as varchar))) as status,
        try_cast(order_date as date) as order_date
    from source
),

cleaned as (
    select
        order_id,
        customer_id,
        product_name,
        category,
        quantity,
        unit_price,
        status,
        order_date,
        quantity * unit_price as revenue
    from typed
    where order_id is not null
      and customer_id is not null
      and product_name is not null
      and quantity is not null
      and quantity > 0
      and unit_price is not null
      and unit_price >= 0
      and status in ('placed', 'paid', 'cancelled')
      and order_date is not null
)

select * from cleaned
