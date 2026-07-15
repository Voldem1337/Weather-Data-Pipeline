import os
import requests
import boto3
from datetime import datetime, timezone

Api_key = os.getenv("OPENWEATHER_API_KEY")

if Api_key == None:
    raise ValueError("OPENWEATHER_API_KEY Not Found")

def fetch_weather_data(city : str, api_key : str) -> dict:
        Api_url = f'https://api.openweathermap.org/data/2.5/weather?appid={api_key}&q={city}&units=metric'
        r = requests.get(Api_url,timeout=10)
        r.raise_for_status()
        return r.json()
def normalize_weather_data(weather_data: dict, ingested_at: datetime) -> dict:
    observed_at = datetime.fromtimestamp(weather_data['dt'], tz = timezone.utc)
    return {
        "city_name": weather_data['name'],
        "weather": weather_data['weather'][0]['description'],
        "temperature": weather_data['main']['temp'],
        "humidity": weather_data['main']['humidity'],
        "wind_speed": weather_data['wind']['speed'],
        "feels_like": weather_data['main']['feels_like'],
        "temp_max": weather_data['main']['temp_max'],
        "temp_min": weather_data['main']['temp_min'],
        "city_id" : weather_data['id'],
        "country_code" : weather_data['sys']['country'],
        "observed_at": observed_at,
        "ingested_at": ingested_at,
    }

def build_key(now_utc: datetime, city: str, filename: str) -> str:
    date = now_utc.strftime('%Y-%m-%d')
    hour = now_utc.strftime('%H')
    city = city.replace(" ", "_")
    key = f'current/dt={date}/hour={hour}/city={city}/{filename}'
    return key

def write_parquet_one(record: dict, path: str) -> None:
    import pandas as pd
    df = pd.DataFrame([record])
    os.makedirs(os.path.dirname(path), exist_ok=True)
    df.to_parquet(path, index=False)


def make_s3_client():
    S3_ENDPOINT = os.getenv("S3_ENDPOINT")
    S3_ACCESS_KEY = os.getenv("S3_ACCESS_KEY")
    S3_SECRET_KEY = os.getenv("S3_SECRET_KEY")
    if S3_ENDPOINT == None or S3_ACCESS_KEY == None or S3_SECRET_KEY == None:
        raise ValueError("Env fail")
    else:
        s3 = boto3.client("s3", endpoint_url = S3_ENDPOINT, aws_access_key_id=S3_ACCESS_KEY, aws_secret_access_key=S3_SECRET_KEY)
        return s3
def upload_file_to_minio(local_path: str, key: str)-> None:
    S3_BUCKET = os.getenv("S3_BUCKET")
    if S3_BUCKET == None:
        raise ValueError("Env fail")


    s3 = make_s3_client()

    print("uploading file to minio")
    s3.upload_file(local_path, S3_BUCKET, key)

def local_path_configurator(city_name: str, timestamp: str) -> str:
    city_name = city_name.replace(" ", "_")
    return f"/tmp/{city_name}/{timestamp}.parquet"


def main():
    time = datetime.now(timezone.utc)
    timestamp = time.strftime('%Y%m%dT%H%M%SZ')

    countries = ['Iceland',  'Norway', 'Spain', 'Egypt', 'Brazil', 'Japan', 'Australia', 'Canada', "New Zealand", "Qatar", "Chile", "Argentina", "India", "Thailand", "Morocco", "Turkey"]

    data = []
    for city in countries:
        weather_data = fetch_weather_data(city, Api_key)
        data.append(weather_data)
    normilized_clear_data = []
    for json_data in data:
        normilized_clear_data.append(normalize_weather_data(json_data, time))

    for record in normilized_clear_data:
        city_name = record['city_name']
        local_path = local_path_configurator(city_name, timestamp)
        write_parquet_one(record, local_path)
        file_name = f"part-{timestamp}.parquet"
        key = build_key(time, city_name, file_name)
        upload_file_to_minio(local_path, key)


if __name__ == "__main__":
    main()
