
from datetime import datetime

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

    assert isinstance(PostgresLoader.clean_value(timestamp), datetime)
    assert isinstance(PostgresLoader.clean_value(np.int64(42)), int)
    assert type(PostgresLoader.clean_value(np.float64(25.5))) is float

    location_area = ["England", "London"]
    assert PostgresLoader.clean_value(location_area) == location_area


def test_clean_value_rejects_arrays():
    with pytest.raises(TypeError, match="Unexpected value type"):
        PostgresLoader.clean_value(np.array([1, 2, 3]))


def test_record_batches_respects_batch_size():
    df = pd.DataFrame({
        "job_id": ["101", "102", "103", "104", "105"],
        "title": ["A", "B", "C", "D", "E"],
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


def test_record_batches_handles_empty_dataframe():
    df = pd.DataFrame(columns=["job_id", "title"])
    loader = PostgresLoader.__new__(PostgresLoader)

    assert list(loader.record_batches(df)) == []
