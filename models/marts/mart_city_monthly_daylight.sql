-- One row per city and month: average daylight and sun per day.
select
    s.city_id,
    c.city_name,
    c.country,
    date_trunc('month', s.observation_date)  as month_start,
    count(*)                                 as days_observed,
    avg(s.daylight_hours)                    as avg_daylight_hours,
    min(s.daylight_hours)                    as min_daylight_hours,
    max(s.daylight_hours)                    as max_daylight_hours,
    avg(s.sunshine_hours)                    as avg_sunshine_hours,
    avg(s.shortwave_radiation_mj_m2)         as avg_radiation_mj_m2
from {{ ref('stg_open_meteo__daily_daylight') }} as s
inner join {{ ref('cities') }} as c using (city_id)
group by 1, 2, 3, 4
