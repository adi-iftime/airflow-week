-- Singular test: fail if any staged order has non-positive quantity.
-- Returns failing rows (dbt fails the test when this query returns rows).

select
    order_id,
    quantity
from {{ ref('stg_orders') }}
where quantity <= 0
