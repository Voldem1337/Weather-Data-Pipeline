# Weather Pipeline

End-to-end data engineering pipeline that collects weather data from OpenWeather API, stores it in MinIO (S3), transforms it with dbt (DuckDB), and orchestrates everything with Apache Airflow.

## Architecture

```
OpenWeather API → MinIO (S3 / Parquet) → DuckDB → dbt (staging + marts) → Airflow (orchestration)
```

### Data flow

1. **Extract** — Airflow triggers `extract_weather.py` every hour. It fetches current weather for 16 cities and uploads partitioned Parquet files to MinIO.
2. **Raw layer (MinIO)** — Data is stored historically, never overwritten:
   ```
   s3://weather-raw/current/dt=YYYY-MM-DD/hour=HH/city=CityName/part-*.parquet
   ```
3. **Staging (dbt)** — DuckDB reads Parquet files directly from MinIO via `httpfs`. `stg_weather_current` normalizes fields and types.
4. **Marts (dbt)** — Analytical models built on top of staging:
   - `dim_city` — unique cities reference table
   - `fct_weather_observations` — incremental fact table, deduplicated by `(city_id, observed_at)`
   - `city_weather_summary` — avg/max temperature, wind speed, observation count per city (last 7 days)
   - `windiest_city` — city with highest average wind speed
   - `comfort_delta` — difference between real and feels-like temperature per city
   - `avg_stddev` — temperature anomalies using 2-sigma rule
5. **Airflow DAG** — `extract → dbt_run → dbt_test`, runs hourly with 3 retries.

## Tech stack

| Tool | Purpose |
|------|---------|
| Python 3.13 | Data ingestion |
| OpenWeather API | Weather data source |
| MinIO | Local S3-compatible data lake |
| DuckDB | Analytical SQL engine |
| dbt-duckdb | Data transformations |
| Apache Airflow | Orchestration |
| Docker / Docker Compose | Local environment |

## Getting started

### Prerequisites

- Docker Desktop installed and running
- OpenWeather API key (free tier at [openweathermap.org](https://openweathermap.org))

### Setup

1. Clone the repository and navigate to the project folder:
   ```bash
   cd weather-pipeline
   ```

2. Copy the example env file and fill in your API key:
   ```bash
   cp .env.example .env
   ```
   Open `.env` and set `OPENWEATHER_API_KEY=your_key_here`.

3. Start all services:
   ```bash
   docker-compose up -d
   ```

4. Wait ~30 seconds, then open:
   - **Airflow UI:** http://localhost:8080 (login: `admin` / `admin`)
   - **MinIO UI:** http://localhost:9001 (login: `minioadmin` / `minioadmin123`)

5. In Airflow, find the `weather_pipeline` DAG and trigger it manually with the ▶ button.

## Running dbt manually

```bash
docker-compose exec airflow dbt run --project-dir /opt/airflow/dbt/weather_dbt --profiles-dir /opt/airflow/dbt/weather_dbt
docker-compose exec airflow dbt test --project-dir /opt/airflow/dbt/weather_dbt --profiles-dir /opt/airflow/dbt/weather_dbt
```

## Analytical queries

Query results are available in DuckDB after `dbt run`. Example queries:

```sql
-- Average temperature per city (last 7 days)
SELECT city_name, avg_temperature FROM city_weather_summary ORDER BY avg_temperature DESC;

-- Maximum temperature across all time
SELECT city_name, MAX(temperature) as max_temp FROM fct_weather_observations GROUP BY city_name ORDER BY max_temp DESC;

-- Windiest city
SELECT * FROM windiest_city;

-- Observation count per city
SELECT city_name, observation_count FROM city_weather_summary ORDER BY observation_count DESC;
```

## Project structure

```
weather-pipeline/
├── airflow/
│   └── dags/
│       └── weather_pipeline_dag.py   # Hourly DAG
├── dbt/
│   ├── weather_dbt/
│   │   ├── models/
│   │   │   ├── staging/
│   │   │   │   ├── stg_weather_current.sql
│   │   │   │   └── schema.yml
│   │   │   └── marts/
│   │   │       ├── dim_city.sql
│   │   │       ├── fct_weather_observations.sql
│   │   │       ├── city_weather_summary.sql
│   │   │       ├── windiest_city.sql
│   │   │       ├── comfort_delta.sql
│   │   │       ├── avg_stddev.sql
│   │   │       └── schema.yml
│   │   ├── dbt_project.yml
│   │   └── profiles.yml
│   └── duckdb_read.py                # Manual analytics + charts
├── ingestion/
│   └── app/
│       └── extract_weather.py        # OpenWeather API fetcher
├── docker-compose.yml
├── .env.example
└── README.md
```