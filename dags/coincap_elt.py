import csv
import os
from datetime import datetime, timedelta

import polars as pl
import requests
from cuallee import Check, CheckLevel

from airflow import DAG
from airflow.decorators import task
from airflow.models import Variable
from airflow.operators.bash import BashOperator
from airflow.operators.dummy import DummyOperator

with DAG(
    "coincap_elt",
    description="DAG to fetch exchange data from CoinGecko API, validate with cuallee, and render Quarto dashboard",
    schedule_interval=timedelta(days=1),
    start_date=datetime(2023, 1, 1),
    catchup=False,
) as dag:
    url = "https://api.coingecko.com/api/v3/exchanges"
    airflow_home = os.getenv("AIRFLOW_HOME", "/opt/airflow")
    file_path = f"{airflow_home}/data/coincap_exchanges.csv"

    @task
    def fetch_coingecko_exchanges(url: str, file_path: str) -> str:
        api_key = Variable.get(
            "coingecko_api_key", default_var=None
        ) or os.getenv("AIRFLOW_VAR_COINGECKO_API_KEY")
        headers = {"accept": "application/json"}
        if api_key:
            headers["x-cg-demo-api-key"] = api_key

        response = requests.get(url, headers=headers, timeout=30)
        response.raise_for_status()
        payload = response.json()

        # CoinGecko /api/v3/exchanges returns a list of exchange dicts
        exchanges = (
            payload if isinstance(payload, list) else payload.get("data", [])
        )
        if not exchanges:
            raise ValueError("No exchange records returned from CoinGecko API")

        os.makedirs(os.path.dirname(file_path), exist_ok=True)
        keys = list(exchanges[0].keys())
        with open(file_path, "w", newline="", encoding="utf-8") as f:
            dict_writer = csv.DictWriter(
                f, fieldnames=keys, extrasaction="ignore"
            )
            dict_writer.writeheader()
            dict_writer.writerows(exchanges)

        return file_path

    @task
    def validate_completeness(
        csv_path: str, column_name: str = "name"
    ) -> list[str]:
        pl_df = pl.read_csv(csv_path, infer_schema_length=1000)
        check = Check(CheckLevel.ERROR, "Completeness")
        validation_results_df = check.is_complete(column_name).validate(pl_df)
        return validation_results_df["status"].to_list()

    @task.branch
    def check_data_quality(validation_results: list[str]) -> list[str]:
        if "FAIL" not in validation_results:
            return ["generate_dashboard"]
        return ["stop_pipeline"]

    stop_pipeline = DummyOperator(task_id="stop_pipeline")

    markdown_path = f"{airflow_home}/visualization"
    q_cmd = (
        f"cd {markdown_path} && quarto render {markdown_path}/dashboard.qmd"
    )
    gen_dashboard = BashOperator(
        task_id="generate_dashboard",
        bash_command=q_cmd,
    )

    fetched_file = fetch_coingecko_exchanges(url, file_path)
    validation_results = validate_completeness(fetched_file, "name")
    branch_decision = check_data_quality(validation_results)

    branch_decision >> [gen_dashboard, stop_pipeline]
