
import json
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import pandas as pd
import pytest
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError

from job_market_pipeline.load.postgres_loader import PostgresLoader
from job_market_pipeline.transform.job_transformer import JobTransformer


SNAPSHOT = (
    Path(__file__).resolve().parents[1]
    / "data/snapshots/adzuna_jobs_20261017_170046.jsonl"
)


@pytest.fixture(scope="module")
def tables():
    with SNAPSHOT.open(encoding="utf-8") as file:
        jobs = [json.loads(line) for line in file if line.strip()]

    return JobTransformer().transform(jobs)


@pytest.fixture
def db():
    loader = PostgresLoader()
    engine = loader.engine

    try:
        with engine.connect() as connection:
            database = connection.execute(
                text("SELECT current_database()")
            ).scalar_one()

            if database != "job_market_test":
                pytest.fail(f"Unsafe database: {database}")

            connection.rollback()
            transaction = connection.begin()

            @contextmanager
            def begin():
                with connection.begin_nested():
                    yield connection

            loader.engine = SimpleNamespace(begin=begin)

            try:
                yield loader, connection
            finally:
                if transaction.is_active:
                    transaction.rollback()
    finally:
        engine.dispose()


def make_tables(tables):
    jobs = tables["fact_jobs"]
    companies = tables["dim_company"]
    locations = tables["dim_location"]
    dates = tables["dim_date"]

    valid_companies = jobs["company_name"].isin(
        companies["company_name"]
    )

    valid_locations = pd.MultiIndex.from_frame(
        jobs[["country_code", "location_name"]]
    ).isin(
        pd.MultiIndex.from_frame(
            locations[["country_code", "location_name"]]
        )
    )

    valid_dates = jobs["date_key"].isin(dates["date_key"])

    candidates = jobs.loc[
        jobs["company_name"].notna()
        & jobs["location_name"].notna()
        & valid_companies
        & valid_locations
        & valid_dates
    ]

    if candidates.empty:
        pytest.fail("No job with matching dimension records")

    job = candidates.iloc[0]

    result = {
        name: df.iloc[0:0].copy()
        for name, df in tables.items()
    }

    result["dim_company"] = companies.loc[
        companies["company_name"] == job["company_name"]
    ].copy()

    result["dim_location"] = locations.loc[
        (locations["country_code"] == job["country_code"])
        & (locations["location_name"] == job["location_name"])
    ].copy()

    result["dim_date"] = dates.loc[
        dates["date_key"] == job["date_key"]
    ].copy()

    result["fact_jobs"] = candidates.iloc[[0]].copy()
    result["fact_jobs"]["job_id"] = f"test_{uuid4().hex}"

    return result


def get_job(connection, job):
    return connection.execute(
        text("""
            SELECT title, ingested_at
            FROM fact_jobs
            WHERE country_code = :country_code
              AND job_id = :job_id
        """),
        {
            "country_code": job["country_code"],
            "job_id": job["job_id"],
        },
    ).mappings().one()


def test_load_inserts_records(db, tables):
    loader, connection = db
    test_tables = make_tables(tables)

    loader.load(test_tables)

    job = test_tables["fact_jobs"].iloc[0]
    stored = get_job(connection, job)

    assert stored["title"] == job["title"]
    assert pd.Timestamp(stored["ingested_at"]) == pd.Timestamp(
        job["ingested_at"]
    )


def test_repeated_load_is_idempotent(db, tables):
    loader, connection = db
    test_tables = make_tables(tables)

    loader.load(test_tables)
    loader.load(test_tables)

    job = test_tables["fact_jobs"].iloc[0]

    count = connection.execute(
        text("""
            SELECT COUNT(*)
            FROM fact_jobs
            WHERE country_code = :country_code
              AND job_id = :job_id
        """),
        {
            "country_code": job["country_code"],
            "job_id": job["job_id"],
        },
    ).scalar_one()

    assert count == 1


def test_newer_ingestion_updates_job(db, tables):
    loader, connection = db
    test_tables = make_tables(tables)

    loader.load(test_tables)

    updated = {
        name: df.copy()
        for name, df in test_tables.items()
    }

    job = test_tables["fact_jobs"].iloc[0]
    index = updated["fact_jobs"].index[0]
    newer_time = pd.Timestamp(job["ingested_at"]) + pd.Timedelta(days=1)

    updated["fact_jobs"].at[index, "title"] = "Updated title"
    updated["fact_jobs"].at[index, "ingested_at"] = newer_time

    loader.load(updated)

    stored = get_job(connection, job)

    assert stored["title"] == "Updated title"
    assert pd.Timestamp(stored["ingested_at"]) == newer_time


def test_older_ingestion_does_not_overwrite_job(db, tables):
    loader, connection = db
    test_tables = make_tables(tables)

    loader.load(test_tables)

    older = {
        name: df.copy()
        for name, df in test_tables.items()
    }

    job = test_tables["fact_jobs"].iloc[0]
    index = older["fact_jobs"].index[0]

    older["fact_jobs"].at[index, "title"] = "Outdated title"
    older["fact_jobs"].at[index, "ingested_at"] = (
        pd.Timestamp(job["ingested_at"]) - pd.Timedelta(days=1)
    )

    loader.load(older)

    stored = get_job(connection, job)

    assert stored["title"] == job["title"]
    assert pd.Timestamp(stored["ingested_at"]) == pd.Timestamp(
        job["ingested_at"]
    )


def test_failed_load_rolls_back(db, tables):
    loader, connection = db
    test_tables = make_tables(tables)

    company = f"rollback_{uuid4().hex}"

    test_tables["dim_company"] = pd.DataFrame({
        "company_name": [company]
    })

    index = test_tables["fact_jobs"].index[0]
    test_tables["fact_jobs"].at[index, "company_name"] = company
    test_tables["fact_jobs"].at[index, "date_key"] = 99999999

    with pytest.raises(IntegrityError):
        loader.load(test_tables)

    count = connection.execute(
        text("""
            SELECT COUNT(*)
            FROM dim_company
            WHERE company_name = :company
        """),
        {"company": company},
    ).scalar_one()

    assert count == 0


def test_location_arrays(db, tables):
    loader, connection = db

    locations = tables["dim_location"]

    populated = locations.loc[
        locations["location_area"].map(
            lambda value: isinstance(value, list) and bool(value)
        )
    ]

    if populated.empty:
        pytest.skip("No location arrays in snapshot")

    test_tables = {
        name: df.iloc[0:0].copy()
        for name, df in tables.items()
    }

    location = populated.iloc[[0]].copy()
    location["location_name"] = f"test_location_{uuid4().hex}"

    test_tables["dim_location"] = location

    loader.load(test_tables)

    expected = location.iloc[0]

    stored = connection.execute(
        text("""
            SELECT location_area
            FROM dim_location
            WHERE country_code = :country_code
              AND location_name = :location_name
        """),
        {
            "country_code": expected["country_code"],
            "location_name": expected["location_name"],
        },
    ).scalar_one()

    assert stored == expected["location_area"]


def test_missing_tables(db):
    loader, _ = db

    with pytest.raises(ValueError, match="Missing tables"):
        loader.load({"dim_company": pd.DataFrame()})


def test_missing_columns(db, tables):
    loader, _ = db

    invalid = dict(tables)
    invalid["fact_jobs"] = tables["fact_jobs"].drop(
        columns=["company_name"]
    )

    with pytest.raises(ValueError, match="missing columns"):
        loader.load(invalid)
