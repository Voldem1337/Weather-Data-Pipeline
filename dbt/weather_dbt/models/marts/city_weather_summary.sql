{{ config(materialized='view') }}

select
  city_id,
  city_name,
  avg(temperature) as avg_temperature,
  avg(feels_like) as avg_feels_like,
  avg(humidity) as avg_humidity,
  avg(wind_speed) as avg_wind_speed,
  MAX(temperature) as max_temperature,
  COUNT(*) as observation_count
from {{ ref('stg_weather_current') }}
where observed_at >= Now() - INTERVAL '7 days'
group by city_id, city_name