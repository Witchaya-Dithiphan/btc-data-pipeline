"""Tests for pipeline/load_to_bigquery.py with a fake database and a fake BigQuery."""
from types import SimpleNamespace

import pandas as pd

from pipeline import load_to_bigquery as loader


class FakeClient:
    """Loads nothing; only records what it was asked to load."""

    def __init__(self):
        self.loads = []

    def load_table_from_dataframe(self, df, destination, job_config):
        self.loads.append((destination, df, job_config.write_disposition))
        return SimpleNamespace(result=lambda: None)


def test_load(monkeypatch):
    # Both columns are completely empty, like in quality_checks today.
    fake = pd.DataFrame({"run_id": [None], "detail": [None]})
    monkeypatch.setattr(loader.pd, "read_sql", lambda sql, engine: fake)

    client = FakeClient()
    loader.load(None, client)

    assert [destination for destination, df, mode in client.loads] == [f"staging.{t}" for t in loader.TABLES]
    # WRITE_APPEND once doubled every row on the second run.
    assert all(mode == "WRITE_TRUNCATE" for destination, df, mode in client.loads)

    # Without astype, BigQuery guesses INTEGER for an all-empty column.
    quality = client.loads[loader.TABLES.index("quality_checks")][1]
    assert quality["run_id"].dtype == "str"
    assert quality["detail"].dtype == "str"
