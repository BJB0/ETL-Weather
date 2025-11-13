from airflow import DAG
from airflow.providers.http.hooks.http import HttpHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.decorators import task
from datetime import datetime, timedelta
import logging
import json

log = logging.getLogger(__name__)

# Location (London)
LATITUDE = '51.5074'
LONGITUDE = '-0.1278'

POSTGRES_CONN_ID = 'postgres_default'
API_CONN_ID = 'open_meteo_api'

default_args = {
    'owner': 'airflow',
    'start_date': datetime.now() - timedelta(days=1),
}

with DAG(
    dag_id='weather_etl_pipeline',
    default_args=default_args,
    schedule='@daily',
    catchup=False,
    tags=["example", "weather"]
) as dag:

    @task()
    def extract_weather_data():
        """Extract weather data from Open-Meteo API using Airflow connection."""
        http_hook = HttpHook(http_conn_id=API_CONN_ID, method='GET')

        # If your connection Base URL is https://api.open-meteo.com then endpoint below is fine
        endpoint = f'/v1/forecast?latitude={LATITUDE}&longitude={LONGITUDE}&current_weather=true'

        response = http_hook.run(endpoint)
        if response.status_code == 200:
            return response.json()
        else:
            raise Exception(f"Failed to fetch the weather data: status={response.status_code}, body={response.text}")

    @task()
    def transform_weather_data(weather_data: dict):
        """Transform the extracted weather data to a flat dict for DB load."""
        current_weather = weather_data.get('current_weather') or {}
        transformed = {
            'latitude': float(LATITUDE),
            'longitude': float(LONGITUDE),
            'temperature': current_weather.get('temperature'),
            'windspeed': current_weather.get('windspeed'),
            'winddirection': current_weather.get('winddirection'),
            'weathercode': current_weather.get('weathercode'),
        }
        return transformed

    @task(retries=2, retry_delay=timedelta(seconds=30))
    def load_weather_data(transformed_data: dict):
        """Load the transformed weather data into Postgres (safe SQL + logging)."""
        pg_hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)

        # sanity check
        required = ['latitude', 'longitude', 'temperature', 'windspeed', 'winddirection', 'weathercode']
        if not all(k in transformed_data for k in required):
            raise ValueError(f"Missing keys in transformed_data: {list(transformed_data.keys())}")

        conn = None
        try:
            conn = pg_hook.get_conn()
            cursor = conn.cursor()

            # Safe CREATE TABLE (use non-reserved column name created_at)
            cursor.execute("""
            CREATE TABLE IF NOT EXISTS weather_data (
                latitude DOUBLE PRECISION,
                longitude DOUBLE PRECISION,
                temperature DOUBLE PRECISION,
                windspeed DOUBLE PRECISION,
                winddirection DOUBLE PRECISION,
                weathercode INTEGER,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
            """)

            # Insert the row - 6 columns -> 6 placeholders
            cursor.execute(
                """
                INSERT INTO weather_data
                  (latitude, longitude, temperature, windspeed, winddirection, weathercode)
                VALUES (%s, %s, %s, %s, %s, %s)
                """,
                (
                    transformed_data['latitude'],
                    transformed_data['longitude'],
                    transformed_data['temperature'],
                    transformed_data['windspeed'],
                    transformed_data['winddirection'],
                    transformed_data['weathercode'],
                )
            )

            conn.commit()
            cursor.close()
            log.info("Inserted weather row: %s", transformed_data)

        except Exception:
            log.exception("Failed to load data into Postgres")
            if conn:
                conn.rollback()
            raise
        finally:
            if conn:
                conn.close()

    # DAG flow
    raw = extract_weather_data()
    transformed = transform_weather_data(raw)
    load_weather_data(transformed)