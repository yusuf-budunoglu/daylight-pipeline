-- "Daylight gap": how much of the possible daylight actually has direct sun.
-- A roof window only brings in direct light in the hours the sun is really out.
select
    city_id,
    city_name,
    country,
    month_start,
    days_observed,
    avg_daylight_hours * days_observed                              as possible_daylight_hours,
    avg_sunshine_hours * days_observed                              as sunshine_hours,
    (avg_daylight_hours - avg_sunshine_hours) * days_observed       as daylight_gap_hours,
    avg_sunshine_hours / nullif(avg_daylight_hours, 0)              as sunshine_share
from {{ ref('mart_city_monthly_daylight') }}
