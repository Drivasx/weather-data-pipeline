import json
import boto3
import requests
import snowflake.connector
from datetime import datetime, timedelta

from tomlkit import key
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.models import Variable
import os


CITIES = [
    {"name": "Bogota",      "lat": 4.71,  "lon": -74.07},
    {"name": "Medellin",    "lat": 6.25,  "lon": -75.56},
    {"name": "Sao Paulo",   "lat": -23.55, "lon": -46.63},
    {"name": "Buenos Aires","lat": -34.60, "lon": -58.38},
    {"name": "Lima",        "lat": -12.04, "lon": -77.03},
]

S3_BUCKET = os.getenv("S3_BUCKET")
S3_PREFIX = "weather/raw"

default_args = {
    "owner":            "data-eng",
    "retries":          2,
    "retry_delay":      timedelta(minutes=5),
    "email_on_failure": False,
}


def extract_weather(**context):
    execution_date = context["ds"]
    results = []

    for city in CITIES:
        url = (
            f"https://api.open-meteo.com/v1/forecast"
            f"?latitude={city['lat']}&longitude={city['lon']}"
            f"&current_weather=true"
        )
        response = requests.get(url, timeout=10)
        response.raise_for_status()
        data = response.json()

        results.append({
            "city":        city["name"],
            "latitude":    city["lat"],
            "longitude":   city["lon"],
            "temperature": data["current_weather"]["temperature"],
            "windspeed":   data["current_weather"]["windspeed"],
            "weathercode": data["current_weather"]["weathercode"],
            "timestamp":   data["current_weather"]["time"],
        })

        context["ti"].xcom_push(key="weather_data", value=results)
        print(f"Extraidos datos de {len(results)} ciudades")


def load_to_s3(**context):
    weather_data = context["ti"].xcom_pull(key="weather_data", task_ids="extract_weather")
    execution_date = context["ds"]

    s3_key = f"{S3_PREFIX}/{execution_date}/weather.json"
    s3 = boto3.client("s3")

    s3.put_object(
        Bucket=S3_BUCKET,
        Key=s3_key,
        Body=json.dumps(weather_data, indent=2),
        ContentType="application/json"
    )

    print(f"Guardado en s3://{S3_BUCKET}/{s3_key}")
    context["ti"].xcom_push(key="s3_key", value=s3_key)


def load_to_snowflake(**context):
    weather_data = context["ti"].xcom_pull(key="weather_data", task_ids="extract_weather")

    conn = snowflake.connector.connect(
        account=os.getenv("SNOWFLAKE_ACCOUNT"),
        user=os.getenv("SNOWFLAKE_USER"),
        private_key_file="/opt/airflow/keys/rsa_key.p8",
        database=os.getenv("SNOWFLAKE_DATABASE"),
        schema=os.getenv("SNOWFLAKE_SCHEMA"),
        warehouse=os.getenv("SNOWFLAKE_WAREHOUSE")
    )

    cursor = conn.cursor()
    inserted = 0

    for row in weather_data:
        cursor.execute("""
                        INSERT INTO weather_data
                            (city, latitude, longitude, temperature, windspeed, weathercode, timestamp)
                        VALUES
                            (%s, %s, %s, %s, %s, %s, %s)
                       """, (
                            row["city"],
                            row["latitude"],
                            row["longitude"],
                            row["temperature"],
                            row["windspeed"],
                            row["weathercode"],
                            row["timestamp"],
                       ))
        inserted += 1

    conn.commit()
    cursor.close()
    conn.close()
    print(f"Insertadas {inserted} filas en Snowflake")


with DAG(
    dag_id="weather_pipeline",
    description="Extrae clima de Open-Meteo",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule_interval="@daily",
    catchup=False,
    tags=["weather", "s3", "snowflake"]
) as dag:
    
    t1 = PythonOperator(
        task_id="extract_weather",
        python_callable=extract_weather
    )

    t2 = PythonOperator(
        task_id="load_to_s3",
        python_callable=load_to_s3
    )

    t3 = PythonOperator(
        task_id="load_to_snowflake",
        python_callable=load_to_snowflake
    )

    t1 >> t2 >> t3