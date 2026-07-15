import os
import duckdb
import matplotlib.pyplot as plt


def connect_to_minio(date: str = "*", hour: str = "*"):
    S3_ENDPOINT = os.getenv("S3_ENDPOINT")
    S3_ACCESS_KEY = os.getenv("S3_ACCESS_KEY")
    S3_SECRET_KEY = os.getenv("S3_SECRET_KEY")

    if S3_ENDPOINT is None or S3_ACCESS_KEY is None or S3_SECRET_KEY is None:
        raise ValueError("Env fail")

    con = duckdb.connect()
    con.execute("""
        INSTALL httpfs;
        LOAD httpfs;
    """)
    con.execute(f"""
        SET s3_endpoint = '{S3_ENDPOINT}';
        SET s3_access_key_id = '{S3_ACCESS_KEY}';
        SET s3_secret_access_key = '{S3_SECRET_KEY}';
        SET s3_use_ssl = false;
        SET s3_url_style = 'path';
    """)

    result = query_weather(con, date, hour)
    result.to_csv("weather_result.csv", index=False)

    return con


def crating_tables(result):
    print("Average temperature is:", result["temperature"].mean())
    result_sorted = result.sort_values("temperature", ascending=False)
    print(result_sorted.head())
    df_city = result[result["city_name"] == "Tallinn"]
    print(df_city)
    result.plot(x="city_name", y=["temp_min", "feels_like", "temp_max"], kind="line")
    plt.show()
    result.plot(x="city_name", y=["temperature", "wind_speed"], kind="bar")
    plt.show()


def query_weather(con, date: str, hour: str):
    key = create_key(date=date, hour=hour)
    query = f"""
        SELECT city_name, temperature, weather, wind_speed, observed_at
        FROM read_parquet('{key}')
    """
    return con.execute(query).df()

def query_avg_wind_speed_by_day(con) -> None:
    query = """
            SELECT city_name, \
                   DATE_TRUNC('day', observed_at) as date,
                AVG(wind_speed) as avg_wind_speed
            FROM read_parquet('s3://weather-raw/current/dt=*/hour=*/*/*.parquet')
            GROUP BY DATE_TRUNC('day', observed_at), city_name
            ORDER BY date \
            """
    df = con.execute(query).df()

    fig, ax = plt.subplots(figsize=(14, 6))
    for city in df["city_name"].unique():
        city_df = df[df["city_name"] == city]
        ax.plot(city_df["date"], city_df["avg_wind_speed"],marker='o', label=city)
    ax.set_title("average Daily Wind Speed by City")
    ax.set_xlabel("Date")
    ax.set_ylabel("M/S")
    ax.legend(loc="upper left", bbox_to_anchor=(1, 1))
    ax.grid(True)
    plt.tight_layout()
    plt.savefig("avg_wind_speed_by_day.png", dpi=150)
    plt.show()
    print("avg_wind_speed_by_day.png")

def query_avg_humidity_by_day(con) -> None:
    query = """
            SELECT city_name, \
                   DATE_TRUNC('day', observed_at) as date,
                AVG(humidity) as avg_humidity
            FROM read_parquet('s3://weather-raw/current/dt=*/hour=*/*/*.parquet')
            GROUP BY DATE_TRUNC('day', observed_at), city_name
            ORDER BY date \
            """
    df = con.execute(query).df()

    fig, ax = plt.subplots(figsize=(14, 6))
    for city in df["city_name"].unique():
        city_df = df[df["city_name"] == city]
        ax.plot(city_df["date"], city_df["avg_humidity"],marker='o', label=city)
    ax.set_title("Average daily humidity by City")
    ax.set_xlabel("Date")
    ax.set_ylabel("%")
    ax.legend(loc="upper left", bbox_to_anchor=(1, 1))
    ax.grid(True)
    plt.tight_layout()
    plt.savefig("avg_humidity_by_day.png", dpi=150)
    plt.show()
    print("avg_precipitation_by_day.png")

def query_avg_temp_by_day(con) -> None:
    query = """
        SELECT
            city_name,
            DATE_TRUNC('day', observed_at) as date,
            AVG(temperature) as avg_temp
        FROM read_parquet('s3://weather-raw/current/dt=*/hour=*/*/*.parquet')
        GROUP BY DATE_TRUNC('day', observed_at), city_name
        ORDER BY date
    """
    df = con.execute(query).df()

    fig, ax = plt.subplots(figsize=(14, 6))
    for city in df["city_name"].unique():
        city_df = df[df["city_name"] == city]
        ax.plot(city_df["date"], city_df["avg_temp"], marker='o', label=city)

    ax.set_title("Average Daily Temperature by City")
    ax.set_xlabel("Date")
    ax.set_ylabel("°C")
    ax.legend(loc="upper left", bbox_to_anchor=(1, 1))
    ax.grid(True)
    plt.tight_layout()
    plt.savefig("avg_temp_by_day.png", dpi=150)
    plt.show()
    print("Saved: avg_temp_by_day.png")


def query_daily_temperature(con, date: str, hour: str = "*"):
    key = create_key(date=date, hour=hour)

    hour_filter = f"AND HOUR(observed_at) = {int(hour)}" if hour != "*" else ""

    query = f"""
        SELECT
            city_name,
            DATE_TRUNC('day', observed_at) AS date,
            temperature,
            observed_at
        FROM read_parquet('{key}')
        WHERE 1=1
        {hour_filter}
        ORDER BY date, city_name
    """

    try:
        return con.execute(query).df()
    except Exception as e:
        print(f"⚠️ No data or error for {date} hour={hour}: {e}")
        return None


def query_for_tables(con, date: str, hour: str):
    key = create_key(date=date, hour=hour)
    query = f"""
        SELECT *
        FROM read_parquet('{key}')
    """
    return con.execute(query).df()


def create_key(date: str, hour: str) -> str:
    if hour == "*":
        hour = "hour=*"
    else:
        hour = "hour=" + hour.strip().zfill(2)
    date = "dt=" + date.strip()
    key = f's3://weather-raw/current/{date}/{hour}/*/*.parquet'
    return key


if __name__ == "__main__":
    con = connect_to_minio("2026-07-14")


    df_all_hours = query_daily_temperature(con, "2026-06-30", "*")
    print("All hours:")
    print(df_all_hours)

    df_hour_19 = query_daily_temperature(con, "2026-06-30", "08")
    print("\nHour 16 only:")
    print(df_hour_19)

    df_other_date = query_daily_temperature(con, "2026-06-29", "*")
    print("\nOther date:")
    print(df_other_date)
    # query_avg_temp_by_day(con)
    # query_avg_wind_speed_by_day(con)
    # query_avg_humidity_by_day(con)