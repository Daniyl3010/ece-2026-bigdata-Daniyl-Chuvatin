-- Exercise 4: the ZIP code must belong to the range of its state (seed state_zip_ranges, USPS 3-digit prefixes).
-- The generator associates random ZIP codes with states: the test is a warning, the issue is monitored.
{{ config(severity='warn') }}
select u.user_id, u.state, u.zip_code
from {{ ref('stg_users') }} u
where not exists (
    select 1
    from {{ ref('state_zip_ranges') }} r
    where r.state = u.state
      and u.zip_code between r.zip_min and r.zip_max
)
