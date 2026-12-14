"""Copy the Postgres tables into the BigQuery "staging" dataset.

Run from the project root:  python -m pipeline.load_to_bigquery
Every run replaces each table completely, so it is safe to rerun. Needs
GOOGLE_APPLICATION_CREDENTIALS in .env (path to a service account key).
"""
import pandas as pd
from google.cloud import bigquery

from pipeline.db import get_engine

# Business tables only; schema_migrations and executor_heartbeat stay local.
TABLES = ["raw_prices", "prices", "features", "signals", "orders", "deals", "quality_checks"]


def load(engine, client):
    """Replace every table in BigQuery staging with the current Postgres rows.

    Both arguments are passed in so the tests can use fakes.
    """
    # Full refresh: the tables are small and the sandbox does not allow MERGE.
    config = bigquery.LoadJobConfig(write_disposition="WRITE_TRUNCATE")

    for table in TABLES:
        df = pd.read_sql(f"SELECT * FROM {table}", engine)

        # These columns are still always empty, so BigQuery would guess INTEGER.
        if table == "quality_checks":
            df = df.astype({"run_id": "str", "detail": "str"})

        job = client.load_table_from_dataframe(df, f"staging.{table}", job_config=config)
        job.result()  # wait for the load and raise if it failed
        print(f"{table}: {len(df)} rows")


if __name__ == "__main__":
    # get_engine() loads .env, so it must run before the BigQuery client.
    engine = get_engine()
    client = bigquery.Client()
    load(engine, client)
