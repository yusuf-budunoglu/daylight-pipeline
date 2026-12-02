-- One row per city and day. Typed, renamed, seconds converted to hours.
select
    cast(city_id as varchar)                           as city_id,
    cast(date as date)                                 as observation_date,
    cast(daylight_duration as double) / 3600.0         as daylight_hours,
    cast(sunshine_duration as double) / 3600.0         as sunshine_hours,
    cast(shortwave_radiation_sum as double)            as shortwave_radiation_mj_m2,
    cast(_loaded_at as timestamp)                      as loaded_at
from {{ source('open_meteo', 'open_meteo_daily') }}
