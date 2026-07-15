SELECT city_id,
       country_code,
       city_name,
       temperature,
       feels_like,
       humidity,
       wind_speed,
       observed_at,
       ingested_at
    from read_parquet('s3://weather-raw/current/*/*/*/*.parquet')