import pandas as pd
import numpy as np
import pytest

from job_market_pipeline.transform.job_transformer import JobTransformer


@pytest.fixture
def transformer():
    return JobTransformer()


@pytest.fixture
def sample_jobs():
    return [
        {
            "id": "101",
            "title": "  Data   Engineer  ",
            "description": " Build   pipelines ",
            "created": "2026-10-10T09:00:00Z",
            "ingested_at": "2026-10-11T10:00:00Z",
            "search_country": "GB",
            "search_role": " Data Engineer ",
            "company": {"display_name": " Acme Ltd "},
            "category": {"label": " IT Jobs ", "tag": "it-jobs"},
            "location": {
                "display_name": " London ",
                "area": ["UK", "London"]
            },
            "latitude": 51.5074,
            "longitude": -0.1278,
            "salary_min": 40000,
            "salary_max": 60000,
            "salary_is_predicted": 1
        },
        {
            "id": "102",
            "title": "Data Analyst",
            "created": "2026-10-12T09:00:00Z",
            "ingested_at": "2026-10-13T10:00:00Z",
            "search_country": "GB",
            "search_role": "Data Analyst",
            "company": {"display_name": "Acme Ltd"},
            "location": {
                "display_name": "London",
                "area": ["UK", "London"]
            },
            "latitude": None,
            "longitude": None,
            "salary_min": None,
            "salary_max": None
        }
    ]


def test_create_dataframe(transformer, sample_jobs):
    df = transformer.create_dataframe(sample_jobs)

    assert isinstance(df, pd.DataFrame)
    assert len(df) == 2
    assert set(transformer.REQUIRED_COLUMNS).issubset(df.columns)


def test_invalid_input(transformer):
    with pytest.raises(TypeError):
        transformer.create_dataframe("not a list")

    with pytest.raises(TypeError):
        transformer.create_dataframe([1, 2, 3])


def test_missing_required_columns(transformer):
    with pytest.raises(ValueError, match="Missing required column"):
        transformer.create_dataframe([{"id": "101"}])


def test_empty_input(transformer):
    with pytest.raises(ValueError, match="No job records provided"):
        transformer.transform([])


def test_flatten_nested_fields(transformer, sample_jobs):
    df = transformer.create_dataframe(sample_jobs)
    result = transformer.flatten_nested_fields(df)

    assert result.loc[0, "company_name"] == " Acme Ltd "
    assert result.loc[0, "category_label"] == " IT Jobs "
    assert result.loc[0, "location_name"] == " London "
    assert result.loc[0, "location_area"] == ["UK", "London"]

    assert "company" not in result.columns
    assert "category" not in result.columns
    assert "location" not in result.columns


def test_clean_text_fields(transformer, sample_jobs):
    df = transformer.create_dataframe(sample_jobs)
    df = transformer.flatten_nested_fields(df)
    result = transformer.clean_text_fields(df)

    assert result.loc[0, "title"] == "Data Engineer"
    assert result.loc[0, "description"] == "Build pipelines"
    assert result.loc[0, "company_name"] == "Acme Ltd"
    assert result.loc[0, "search_country"] == "gb"
    assert result.loc[0, "search_role"] == "data engineer"


def test_invalid_text_is_rejected(transformer, sample_jobs):
    sample_jobs[0]["title"] = "   "

    tables = transformer.transform(sample_jobs)

    assert len(tables["fact_jobs"]) == 1
    assert tables["fact_jobs"].iloc[0]["job_id"] == "102"


def test_numeric_job_id(transformer, sample_jobs):
    sample_jobs[0]["id"] = 101

    tables = transformer.transform(sample_jobs)

    assert "101" in tables["fact_jobs"]["job_id"].tolist()


@pytest.mark.parametrize(
    "value, expected",
    [
        (" 123 ", "123"),
        ("abc123", "abc123"),
        ("   ", None),
        (123, "123"),
        (np.int64(123), "123"),
        (123.0, "123"),
        (123.45, None),
        (True, None),
        (None, None),
        (float("nan"), None),
        (float("inf"), None),
        ([], None),
        ({}, None)
    ]
)
def test_normalize_job_id(transformer, value, expected):
    assert transformer._normalize_job_id(value) == expected

def test_whitespace_only_job_id(transformer, sample_jobs):
    sample_jobs[0]["id"] = "   "

    tables = transformer.transform(sample_jobs)

    assert len(tables["fact_jobs"]) == 1
    assert tables["fact_jobs"].iloc[0]["job_id"] == "102"


def test_missing_nested_fields(transformer, sample_jobs):
    sample_jobs[0]["company"] = None
    sample_jobs[0]["location"] = None

    tables = transformer.transform(sample_jobs)
    fact = tables["fact_jobs"]

    job = fact[fact["job_id"] == "101"].iloc[0]

    assert pd.isna(job["company_name"])
    assert pd.isna(job["location_name"])
    assert len(fact) == 2


def test_convert_data_types(transformer, sample_jobs):
    df = transformer.create_dataframe(sample_jobs)
    df = transformer.flatten_nested_fields(df)
    df = transformer.clean_text_fields(df)
    result = transformer.convert_data_types(df)

    assert result.loc[0, "salary_min"] == 40000
    assert result.loc[0, "salary_max"] == 60000
    assert result.loc[0, "salary_is_predicted"] == True
    assert pd.isna(result.loc[1, "salary_is_predicted"])
    assert str(result["created"].dt.tz) == "UTC"

def test_boolean_salary_prediction(transformer, sample_jobs):
    sample_jobs[0]["salary_is_predicted"] = True
    sample_jobs[1]["salary_is_predicted"] = False

    df = transformer.create_dataframe(sample_jobs)
    df = transformer.flatten_nested_fields(df)
    df = transformer.clean_text_fields(df)
    result = transformer.convert_data_types(df)

    assert result.loc[0, "salary_is_predicted"] == True
    assert result.loc[1, "salary_is_predicted"] == False


def test_invalid_salary(transformer, sample_jobs):
    sample_jobs[0]["salary_min"] = "invalid"

    tables = transformer.transform(sample_jobs)
    fact = tables["fact_jobs"]

    job = fact[fact["job_id"] == "101"].iloc[0]

    assert pd.isna(job["salary_min"])
    assert len(fact) == 2


def test_infinite_salary(transformer, sample_jobs):
    sample_jobs[0]["salary_min"] = "inf"
    sample_jobs[0]["salary_max"] = "-inf"

    tables = transformer.transform(sample_jobs)
    fact = tables["fact_jobs"]

    job = fact[
        tables["fact_jobs"]["job_id"] == "101"
    ].iloc[0]

    assert pd.isna(job["salary_min"])
    assert pd.isna(job["salary_max"])


def test_negative_salary(transformer, sample_jobs):
    sample_jobs[0]["salary_min"] = -100

    tables = transformer.transform(sample_jobs)
    fact = tables["fact_jobs"]

    job = fact[fact["job_id"] == "101"].iloc[0]

    assert pd.isna(job["salary_min"])
    assert job["salary_max"] == 60000


def test_inconsistent_salary_range(transformer, sample_jobs):
    sample_jobs[0]["salary_min"] = 70000
    sample_jobs[0]["salary_max"] = 40000

    tables = transformer.transform(sample_jobs)
    fact = tables["fact_jobs"]

    job = fact[fact["job_id"] == "101"].iloc[0]

    assert pd.isna(job["salary_min"])
    assert pd.isna(job["salary_max"])


def test_invalid_coordinates(transformer, sample_jobs):
    sample_jobs[0]["latitude"] = 200
    sample_jobs[0]["longitude"] = -250

    tables = transformer.transform(sample_jobs)
    location = tables["dim_location"]

    result = location[location["location_name"] == "London"].iloc[0]

    assert pd.isna(result["latitude"])
    assert pd.isna(result["longitude"])


def test_invalid_location_area(transformer, sample_jobs):
    sample_jobs[0]["location"]["area"] = ["UK", 123]

    df = transformer.create_dataframe(sample_jobs)
    df = transformer.flatten_nested_fields(df)
    df = transformer.clean_text_fields(df)
    result = transformer.convert_data_types(df)

    assert result.loc[0, "location_area"] is None


def test_missing_required_value(transformer, sample_jobs):
    sample_jobs[0]["title"] = None

    tables = transformer.transform(sample_jobs)

    assert len(tables["fact_jobs"]) == 1
    assert tables["fact_jobs"].iloc[0]["job_id"] == "102"


def test_all_invalid_records(transformer, sample_jobs):
    for job in sample_jobs:
        job["title"] = None

    with pytest.raises(ValueError, match="No valid job records remain"):
        transformer.transform(sample_jobs)


def test_invalid_created_timestamp(transformer, sample_jobs):
    sample_jobs[0]["created"] = "invalid-date"

    tables = transformer.transform(sample_jobs)

    assert tables["fact_jobs"]["job_id"].tolist() == ["102"]
    assert tables["dim_date"]["date_key"].tolist() == [20261012]


def test_invalid_ingested_timestamp(transformer, sample_jobs):
    sample_jobs[1]["ingested_at"] = "invalid-date"

    tables = transformer.transform(sample_jobs)

    assert tables["fact_jobs"]["job_id"].tolist() == ["101"]
    assert tables["dim_date"]["date_key"].tolist() == [20261010]


def test_date_attributes(transformer, sample_jobs):
    tables = transformer.transform(sample_jobs)
    dates = tables["dim_date"]

    date = dates[dates["date_key"] == 20261010].iloc[0]

    assert date["year"] == 2026
    assert date["quarter"] == 4
    assert date["month"] == 10
    assert date["day"] == 10
    assert date["day_of_week"] == "Saturday"


def test_duplicate_job(transformer, sample_jobs):
    duplicate = sample_jobs[0].copy()

    duplicate["title"] = "Senior Data Engineer"
    duplicate["ingested_at"] = "2026-10-09T10:00:00Z"
    duplicate["search_role"] = "Senior Data Engineer"

    sample_jobs.append(duplicate)

    tables = transformer.transform(sample_jobs)

    fact = tables["fact_jobs"]
    matches = tables["job_search_matches"]

    assert len(fact) == 2

    job = fact[fact["job_id"] == "101"].iloc[0]
    assert job["title"] == "Data Engineer"

    job_matches = matches[matches["job_id"] == "101"]
    assert len(job_matches) == 2

    assert job["ingested_at"] == pd.Timestamp("2026-10-11T10:00:00Z")


def test_same_id_different_countries(transformer, sample_jobs):
    other = sample_jobs[0].copy()
    other["search_country"] = "US"

    sample_jobs.append(other)

    tables = transformer.transform(sample_jobs)
    fact = tables["fact_jobs"]

    assert len(fact) == 3

    countries = fact.loc[
        fact["job_id"] == "101", "country_code"
    ].tolist()

    assert set(countries) == {"gb", "us"}


def test_duplicate_search_matches(transformer, sample_jobs):
    duplicate = sample_jobs[0].copy()
    sample_jobs.append(duplicate)

    tables = transformer.transform(sample_jobs)

    assert len(tables["fact_jobs"]) == 2
    assert len(tables["job_search_matches"]) == 2


def test_location_prefers_complete_coordinates(transformer, sample_jobs):
    tables = transformer.transform(sample_jobs)
    locations = tables["dim_location"]

    assert len(locations) == 1
    assert locations.iloc[0]["latitude"] == 51.5074
    assert locations.iloc[0]["longitude"] == -0.1278


def test_five_output_tables(transformer, sample_jobs):
    tables = transformer.transform(sample_jobs)

    assert set(tables) == {
        "dim_company",
        "dim_location",
        "dim_date",
        "fact_jobs",
        "job_search_matches"
    }

    assert all(
        isinstance(table, pd.DataFrame)
        for table in tables.values()
    )

    assert len(tables["dim_company"]) == 1
    assert len(tables["dim_location"]) == 1
    assert len(tables["dim_date"]) == 2
    assert len(tables["fact_jobs"]) == 2
    assert len(tables["job_search_matches"]) == 2

    assert "created_at" in tables["fact_jobs"].columns
    assert "created" not in tables["fact_jobs"].columns
