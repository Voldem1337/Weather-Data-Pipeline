{{ config(materialized='view') }}

select
    city_name,
    AVG(feels_like-temperature) as comfort_delta,
    MAX(feels_like-temperature) as max_comfort_delta,
    MIN(feels_like-temperature) as min_comfort_delta
from {{ ref('stg_weather_current') }}
group by city_name