{{ config(materialized='view') }}

select
    city_name,
    AVG(wind_speed) as windspeed
from {{ ref('stg_weather_current') }}
    group by city_name
    order by windspeed desc
    limit 1