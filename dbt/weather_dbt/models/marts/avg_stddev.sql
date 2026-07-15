{{ config(materialized='view') }}

WITH city_stats AS (
    SELECT
        city_name,
        AVG(temperature) as avg_temp,
        STDDEV(temperature) as stddev_temp
    FROM {{ ref('stg_weather_current') }}
    GROUP BY city_name
)
SELECT
    obs.city_name,
    cs.avg_temp + 2 * cs.stddev_temp as upper_bound,
    cs.avg_temp - 2 * cs.stddev_temp as lower_bound,
    obs.temperature,
    obs.observed_at,
    avg_temp
FROM {{ ref('stg_weather_current') }} obs
JOIN city_stats cs ON obs.city_name = cs.city_name
WHERE obs.temperature > cs.avg_temp + 2 * cs.stddev_temp
   OR obs.temperature < cs.avg_temp - 2 * cs.stddev_temp