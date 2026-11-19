from datetime import date, datetime

import numpy as np
import pandas as pd
import pytest

from job_market_pipeline.load.postgres_loader import PostgresLoader


def test_clean_value_converts_missing_values():
    assert PostgresLoader.clean_value(None) is None
    assert PostgresLoader.clean_value(pd.NA) is None
    assert PostgresLoader.clean_value(float("nan")) is None
    assert PostgresLoader.clean_value(pd.NaT) is None


def test_clean_value_converts_data_types():
    timestamp = pd.Timestamp("2026-10-17 12:30:00")

    assert isinstance(
        PostgresLoader.clean_value(timestamp), datetime
    )
    assert isinstance(PostgresLoader.clean_value(np.int64(42)), int)
    assert isinstance(PostgresLoader.clean_value(np.float64(25.5)), float)
    assert isinstance(PostgresLoader.clean_value(np.bool_(True)), bool)


def test_clean_value_preserves_python_dates():
    current_date = date(2026, 10, 17)
    current_datetime = datetime(2026, 10, 17, 12, 30)

    assert PostgresLoader.clean_value(current_date) == current_date
    assert PostgresLoader.clean_value(current_datetime) == current_datetime


def test_clean_value_preserves_lists_and_dictionaries():
    location_area = ["England", "London"]
    metadata = {"source": "adzuna"}

    assert PostgresLoader.clean_value(location_area) == location_area
    assert PostgresLoader.clean_value(metadata) == metadata


def test_clean_value_rejects_unsupported_non_scalars():
    with pytest.raises(TypeError, match="Unexpected value type"):
        PostgresLoader.clean_value(np.array([1, 2, 3]))

    with pytest.raises(TypeError, match="Unexpected value type"):
        PostgresLoader.clean_value((1, 2, 3))


def test_record_batches_respects_batch_size():
    df = pd.DataFrame({
        "job_id": ["101", "102", "103", "104", "105"],
        "title": ["A", "B", "C", "D", "E"]
    })

    loader = PostgresLoader.__new__(PostgresLoader)
    loader.BATCH_SIZE = 2

    batches = list(loader.record_batches(df))

    assert [len(batch) for batch in batches] == [2, 2, 1]

    job_ids = [
        record["job_id"]
        for batch in batches
        for record in batch
    ]

    assert job_ids == ["101", "102", "103", "104", "105"]


def test_record_batches_converts_values():
    df = pd.DataFrame({
        "job_id": [101, 102],
        "salary": [np.nan, 2500.0]
    })

    loader = PostgresLoader.__new__(PostgresLoader)
    loader.BATCH_SIZE = 2

    batches = list(loader.record_batches(df))

    assert batches == [
        [
            {"job_id": 101, "salary": None},
            {"job_id": 102, "salary": 2500.0}
        ]
    ]


def test_record_batches_does_not_mutate_dataframe():
    df = pd.DataFrame({
        "job_id": [101, 102],
        "salary": [np.nan, 2500.0]
    })

    original = df.copy(deep=True)

    loader = PostgresLoader.__new__(PostgresLoader)
    list(loader.record_batches(df))

    pd.testing.assert_frame_equal(df, original)


def test_load_rejects_missing_tables():
    loader = PostgresLoader.__new__(PostgresLoader)

    with pytest.raises(ValueError, match="Missing tables"):
        loader.load({"dim_company": pd.DataFrame()})


def test_load_rejects_non_dataframe_table():
    loader = PostgresLoader.__new__(PostgresLoader)

    tables = {
        name: pd.DataFrame()
        for name in loader.REQUIRED_TABLES
    }

    tables["dim_company"] = []

    with pytest.raises(TypeError, match="must be a DataFrame"):
        loader.load(tables)


def test_load_rejects_missing_columns():
    loader = PostgresLoader.__new__(PostgresLoader)

    tables = {
        name: pd.DataFrame(columns=list(columns))
        for name, columns in loader.REQUIRED_COLUMNS.items()
    }

    tables["dim_company"] = tables["dim_company"].drop(
        columns=["company_name"]
    )

    with pytest.raises(ValueError, match="missing columns"):
        loader.load(tables)


class DummyConnection:

    def __init__(self):
        self.records = []

    def execute(self, query, records):
        self.records.extend(records)


def make_job(company_name, location_name):
    return pd.DataFrame({
        "country_code": ["gb"],
        "company_name": [company_name],
        "location_name": [location_name]
    })


def test_load_jobs_rejects_unresolved_company(monkeypatch):
    loader = PostgresLoader.__new__(PostgresLoader)
    connection = DummyConnection()

    monkeypatch.setattr(
        loader,
        "get_company_ids",
        lambda connection, df: {}
    )

    monkeypatch.setattr(
        loader,
        "get_location_ids",
        lambda connection, df: {}
    )

    df = make_job("Unknown Company", None)

    with pytest.raises(
        ValueError,
        match="Company not found: Unknown Company"
    ):
        loader.load_jobs(connection, df)

    assert connection.records == []


def test_load_jobs_rejects_unresolved_location(monkeypatch):
    loader = PostgresLoader.__new__(PostgresLoader)
    connection = DummyConnection()

    monkeypatch.setattr(
        loader,
        "get_company_ids",
        lambda connection, df: {}
    )

    monkeypatch.setattr(
        loader,
        "get_location_ids",
        lambda connection, df: {}
    )

    df = make_job(None, "Unknown Location")

    with pytest.raises(
        ValueError,
        match="Location not found: gb, Unknown Location"
    ):
        loader.load_jobs(connection, df)

    assert connection.records == []


def test_load_jobs_allows_missing_company_and_location(monkeypatch):
    loader = PostgresLoader.__new__(PostgresLoader)
    connection = DummyConnection()

    monkeypatch.setattr(
        loader,
        "get_company_ids",
        lambda connection, df: {}
    )

    monkeypatch.setattr(
        loader,
        "get_location_ids",
        lambda connection, df: {}
    )

    df = make_job(None, None)

    loader.load_jobs(connection, df)

    assert connection.records == [
        {
            "country_code": "gb",
            "company_id": None,
            "location_id": None
        }
    ]


def test_load_jobs_maps_resolved_foreign_keys(monkeypatch):
    loader = PostgresLoader.__new__(PostgresLoader)
    connection = DummyConnection()

    monkeypatch.setattr(
        loader,
        "get_company_ids",
        lambda connection, df: {"Acme Corp": 10}
    )

    monkeypatch.setattr(
        loader,
        "get_location_ids",
        lambda connection, df: {("gb", "London"): 20}
    )

    df = make_job("Acme Corp", "London")

    loader.load_jobs(connection, df)

    assert connection.records == [
        {
            "country_code": "gb",
            "company_id": 10,
            "location_id": 20
        }
    ]
