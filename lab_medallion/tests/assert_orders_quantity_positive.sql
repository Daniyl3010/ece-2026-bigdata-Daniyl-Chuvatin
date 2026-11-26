-- Exercise 2: the quantity of an order must be strictly positive
select order_id, quantity
from {{ ref('stg_orders') }}
where quantity is null or quantity <= 0
