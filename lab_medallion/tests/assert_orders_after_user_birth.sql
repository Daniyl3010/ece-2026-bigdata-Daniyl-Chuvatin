-- A user cannot order before being born: the test fails if this query returns rows.
-- Since exercise 3, invalid birthdates are replaced with NULL in stg_users, so the test passes.
select
    o.order_id,
    o.ordered_at,
    u.user_id,
    u.birthdate
from {{ ref('stg_orders') }} o
join {{ ref('stg_users') }} u on o.user_id = u.user_id
where o.ordered_at < u.birthdate
