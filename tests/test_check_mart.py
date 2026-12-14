"""Test for the decision in pipeline/check_mart.py; the query itself needs BigQuery."""
from pipeline.check_mart import failed_checks


def test_failed_checks():
    assert failed_checks({"a": 0, "b": 0}) == []
    # A count can be negative: row_difference is below 0 when the mart lost rows.
    assert failed_checks({"a": 0, "b": 5, "c": -1}) == ["b", "c"]
