import json

import numpy as np
import pandas as pd
import pytest

from job_market_pipeline.storage.intermediate import (
    IntermediateStorage,
    TABLE_NAMES,
)


@pytest.fixture
def storage(tmp_path):
    return IntermediateStorage(tmp_path, "test_run")


@pytest.fixture
def sample_tables():
    return {
        "dim_company": pd.DataFrame({
            "company_id": [1, 2],
            "company_name": ["Company A", "Company B"],
        }),
        "dim_location": pd.DataFrame({
            "location_id": [1, 2],
            "location_area": [
                ["UK", "London"],
                ["US", "New York"],
            ],
        }),
        "dim_date": pd.DataFrame({
            "date_id": [1, 2],
            "date": pd.to_datetime([
                "2026-10-20",
                "2026-10-21",
            ]),
        }),
        "fact_jobs": pd.DataFrame({
            "job_id": [101, 102],
            "salary_min": [50000.0, np.nan],
            "contract_time": ["full_time", None],
        }),
        "job_search_matches": pd.DataFrame({
            "job_id": [101, 102],
            "search_role": ["Data Engineer", "Data Analyst"],
        }),
    }


def test_run_id_validation(tmp_path):
    invalid_ids = [
        "",
        " ",
        ".",
        "..",
        "../another_run",
        "run/001",
        "run\\001",
        "run:001",
    ]

    for run_id in invalid_ids:
        with pytest.raises(ValueError):
            IntermediateStorage(tmp_path, run_id)

    storage = IntermediateStorage(tmp_path, "run_001")

    assert storage.run_dir == tmp_path / "run_001"


def test_raw_batches_round_trip(storage):
    batches = [
        [
            {"id": 1, "title": "Data Engineer"},
            {"id": 2, "title": "Data Analyst"},
        ],
        [
            {"id": 3, "title": "Analytics Engineer"},
        ],
    ]

    path = storage.write_raw_batches(iter(batches))

    assert path.is_file()
    assert path.name == "jobs.jsonl"
    assert not (storage.run_dir / "jobs.jsonl.tmp").exists()

    assert storage.read_raw_jobs() == [
        job
        for batch in batches
        for job in batch
    ]


def test_raw_write_failure(storage):
    def failing_batches():
        yield [{"id": 1, "title": "Data Engineer"}]
        raise RuntimeError("Extraction failed")

    with pytest.raises(RuntimeError, match="Extraction failed"):
        storage.write_raw_batches(failing_batches())

    assert not (storage.run_dir / "jobs.jsonl").exists()
    assert not (storage.run_dir / "jobs.jsonl.tmp").exists()


def test_raw_retry_reuses_existing_file(storage):
    original = [[{"id": 1, "title": "Data Engineer"}]]

    first_path = storage.write_raw_batches(original)

    def unexpected_batches():
        raise AssertionError("Extraction should not run again")
        yield []

    second_path = storage.write_raw_batches(unexpected_batches())

    assert first_path == second_path
    assert storage.read_raw_jobs() == original[0]


def test_invalid_raw_record(storage):
    batches = [[{"id": 1, "created": object()}]]

    with pytest.raises(TypeError):
        storage.write_raw_batches(batches)

    assert not (storage.run_dir / "jobs.jsonl").exists()


def test_tables_round_trip(storage, sample_tables):
    paths = storage.write_tables(sample_tables)

    assert len(paths) == 5
    assert all(path.is_file() for path in paths)

    assert (
        storage.run_dir / "tables" / "tables.ready"
    ).is_file()

    assert not (
        storage.run_dir / "tables_staging"
    ).exists()

    restored = storage.read_tables()

    assert set(restored) == set(TABLE_NAMES)

    for name in TABLE_NAMES:
        pd.testing.assert_frame_equal(
            restored[name],
            sample_tables[name],
            check_dtype=False,
        )


def test_location_area_restored_as_lists(storage, sample_tables):
    storage.write_tables(sample_tables)

    restored = storage.read_tables()

    areas = restored["dim_location"]["location_area"].tolist()

    assert areas == [
        ["UK", "London"],
        ["US", "New York"],
    ]

    assert all(isinstance(area, list) for area in areas)


def test_nullable_values_survive(storage, sample_tables):
    storage.write_tables(sample_tables)

    restored = storage.read_tables()

    jobs = restored["fact_jobs"]

    assert pd.isna(jobs.loc[1, "salary_min"])
    assert pd.isna(jobs.loc[1, "contract_time"])
    assert jobs.loc[0, "contract_time"] == "full_time"


def test_empty_tables(storage):
    tables = {
        name: pd.DataFrame({"id": pd.Series(dtype="int64")})
        for name in TABLE_NAMES
    }

    storage.write_tables(tables)

    restored = storage.read_tables()

    for name in TABLE_NAMES:
        assert restored[name].empty
        assert list(restored[name].columns) == ["id"]


def test_missing_table_rejected(storage, sample_tables):
    sample_tables.pop("fact_jobs")

    with pytest.raises(
        ValueError,
        match="Expected exactly five",
    ):
        storage.write_tables(sample_tables)


def test_completed_tables_reused(storage, sample_tables):
    first_paths = storage.write_tables(sample_tables)

    changed_tables = {
        name: table.copy()
        for name, table in sample_tables.items()
    }

    changed_tables["dim_company"].loc[
        0, "company_name"
    ] = "Changed Company"

    second_paths = storage.write_tables(changed_tables)

    assert first_paths == second_paths

    restored = storage.read_tables()

    assert (
        restored["dim_company"].loc[0, "company_name"]
        == "Company A"
    )


def test_missing_parquet_file_rejected(storage, sample_tables):
    storage.write_tables(sample_tables)

    missing_file = (
        storage.run_dir / "tables" / "fact_jobs.parquet"
    )

    missing_file.unlink()

    with pytest.raises(
        RuntimeError,
        match="missing",
    ):
        storage.read_tables()

    with pytest.raises(
        RuntimeError,
        match="missing",
    ):
        storage.write_tables(sample_tables)


def test_missing_completion_marker_rejected(storage, sample_tables):
    storage.write_tables(sample_tables)

    marker = storage.run_dir / "tables" / "tables.ready"
    marker.unlink()

    with pytest.raises(
        RuntimeError,
        match="not ready",
    ):
        storage.read_tables()

    with pytest.raises(
        RuntimeError,
        match="incomplete",
    ):
        storage.write_tables(sample_tables)


def test_interrupted_table_write(storage, sample_tables, monkeypatch):
    original_to_parquet = pd.DataFrame.to_parquet
    calls = 0

    def failing_to_parquet(self, *args, **kwargs):
        nonlocal calls
        calls += 1

        if calls == 3:
            raise RuntimeError("Parquet write failed")

        return original_to_parquet(self, *args, **kwargs)

    monkeypatch.setattr(
        pd.DataFrame,
        "to_parquet",
        failing_to_parquet,
    )

    with pytest.raises(
        RuntimeError,
        match="Parquet write failed",
    ):
        storage.write_tables(sample_tables)

    assert not (storage.run_dir / "tables").exists()
    assert not (storage.run_dir / "tables_staging").exists()


def test_table_write_can_retry_after_failure(
    storage,
    sample_tables,
    monkeypatch,
):
    original_to_parquet = pd.DataFrame.to_parquet
    calls = 0

    def fail_once(self, *args, **kwargs):
        nonlocal calls
        calls += 1

        if calls == 1:
            raise RuntimeError("Temporary failure")

        return original_to_parquet(self, *args, **kwargs)

    monkeypatch.setattr(
        pd.DataFrame,
        "to_parquet",
        fail_once,
    )

    with pytest.raises(RuntimeError, match="Temporary failure"):
        storage.write_tables(sample_tables)

    paths = storage.write_tables(sample_tables)

    assert all(path.is_file() for path in paths)
    assert set(storage.read_tables()) == set(TABLE_NAMES)


def test_different_runs_are_isolated(tmp_path):
    first = IntermediateStorage(tmp_path, "run_001")
    second = IntermediateStorage(tmp_path, "run_002")

    first.write_raw_batches([[{"id": 1}]])
    second.write_raw_batches([[{"id": 2}]])

    assert first.run_dir != second.run_dir
    assert first.read_raw_jobs() == [{"id": 1}]
    assert second.read_raw_jobs() == [{"id": 2}]


def test_cleanup(storage, sample_tables):
    storage.write_raw_batches([[{"id": 1}]])
    storage.write_tables(sample_tables)

    assert storage.run_dir.exists()

    storage.cleanup()

    assert not storage.run_dir.exists()

    storage.cleanup()
