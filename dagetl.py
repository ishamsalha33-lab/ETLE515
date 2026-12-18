from __future__ import annotations

import csv
import io

import pendulum
from airflow.decorators import dag, task
from airflow.providers.http.hooks.http import HttpHook
from airflow.providers.postgres.hooks.postgres import PostgresHook

HTTP_CONN_ID = "http_source"
DWH_CONN_ID = "dwh"
ENDPOINT = "data.csv"
MEASURE = "packet_size"
COUNTRIES = ["FR", "DE", "GB", "ES", "IT", "BE"]

DDL = """
CREATE TABLE IF NOT EXISTS dim_measure (
    measure_id   SERIAL PRIMARY KEY,
    measure_name TEXT NOT NULL UNIQUE
);
CREATE TABLE IF NOT EXISTS dim_country (
    country_id   SERIAL PRIMARY KEY,
    country_code CHAR(2) NOT NULL UNIQUE
);
CREATE TABLE IF NOT EXISTS fact_traffic (
    load_date  DATE   NOT NULL,
    country_id INT    NOT NULL REFERENCES dim_country (country_id),
    measure_id INT    NOT NULL REFERENCES dim_measure (measure_id),
    value      BIGINT NOT NULL,
    PRIMARY KEY (load_date, country_id, measure_id)
);
"""


@dag(
    dag_id="dagetl",
    schedule="@hourly",
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    catchup=False,
    tags=["lab", "etl"],
)
def dagetl():
    @task
    def init_schema() -> None:
        hook = PostgresHook(postgres_conn_id=DWH_CONN_ID)
        hook.run(DDL)
        hook.run(
            "INSERT INTO dim_measure (measure_name) VALUES (%s) "
            "ON CONFLICT (measure_name) DO NOTHING",
            parameters=(MEASURE,),
        )
        for code in COUNTRIES:
            hook.run(
                "INSERT INTO dim_country (country_code) VALUES (%s) "
                "ON CONFLICT (country_code) DO NOTHING",
                parameters=(code,),
            )

    @task(retries=3, retry_delay=pendulum.duration(seconds=5))
    def extract() -> str:
        response = HttpHook(method="GET", http_conn_id=HTTP_CONN_ID).run(ENDPOINT)
        return response.text

    @task
    def transform(raw_csv: str) -> dict[str, int]:
        totals = {code: 0 for code in COUNTRIES}
        rejected = 0
        for row in csv.DictReader(io.StringIO(raw_csv)):
            country = (row.get("country") or "").strip().upper()
            size = (row.get(MEASURE) or "").strip()
            if country not in totals or not size.lstrip("-").isdigit():
                rejected += 1
                continue
            totals[country] += int(size)
        print(f"Totaux: {totals} | lignes rejetees: {rejected}")
        return totals

    @task
    def load(totals: dict[str, int], ds=None) -> None:
        hook = PostgresHook(postgres_conn_id=DWH_CONN_ID)
        sql = """
            INSERT INTO fact_traffic (load_date, country_id, measure_id, value)
            SELECT %s, c.country_id, m.measure_id, %s
            FROM dim_country c, dim_measure m
            WHERE c.country_code = %s AND m.measure_name = %s
            ON CONFLICT (load_date, country_id, measure_id)
            DO UPDATE SET value = EXCLUDED.value
        """
        for code, total in totals.items():
            hook.run(sql, parameters=(ds, total, code, MEASURE))

    schema = init_schema()
    totals = transform(extract())
    schema >> load(totals)


dagetl()