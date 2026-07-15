SELECT DISTINCT city_name,city_id, country_code
from {{ ref('stg_weather_current') }}