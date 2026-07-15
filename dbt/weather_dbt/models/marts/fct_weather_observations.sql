{{
    config(
        materialized='incremental',
        unique_key=['city_id', 'observed_at']
    )
}}

SELECT
    city_id,
    observed_at,
    temperature,
    feels_like,
    humidity,
    wind_speed
FROM {{ ref('stg_weather_current') }}
    {% if is_incremental() %}
where observed_at > (SELECT MAX(observed_at) FROM {{ this }})
    {% endif %}
