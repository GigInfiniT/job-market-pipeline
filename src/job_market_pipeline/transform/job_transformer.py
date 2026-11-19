import logging
from typing import Any

import pandas as pd
import numpy as np

logger = logging.getLogger(__name__)


class JobTransformer:
    """
    Transform Adzuna job records into clean, validated datasets ready for PostgreSQL loading.

        Responsibilities:
            - Convert raw job records to a DataFrame
            - Flatten nested API fields
            - Clean text fields and convert data types
            - Validate records and normalize invalid values
            - Create derived fields for analysis
            - Prepare dimension, fact and search-match datasets
    """

    REQUIRED_COLUMNS = (
        "id",
        "title",
        "created",
        "ingested_at",
        "search_country",
        "search_role"
    )

    TEXT_COLUMNS = [
        "title",
        "description",
        "company_name",
        "category_label",
        "category_tag",
        "location_name",
        "contract_type",
        "contract_time",
        "redirect_url",
        "adref",
        "search_country",
        "search_role"
    ]

    def create_dataframe(
            self, jobs: list[dict[str, Any]]
    ) -> pd.DataFrame:
        """
        Convert raw job records into a DataFrame.
        """
        if not isinstance(jobs, list):
            raise TypeError("Expected a list of job dictionaries")

        if not all(isinstance(job, dict) for job in jobs):
            raise TypeError("Every job must be a dictionary")

        if not jobs:
            raise ValueError("No job records provided")

        df = pd.DataFrame(jobs)

        missing = set(self.REQUIRED_COLUMNS) - set(df.columns)

        if missing:
            raise ValueError(
                f"Missing required column(s): {sorted(missing)}"
            )

        return df

    def flatten_nested_fields(
        self, df: pd.DataFrame
    ) -> pd.DataFrame:
        """
        Extract fields from nested Adzuna objects.
        """

        # Map fields inside nested API objects to flat column names.
        nested_fields = {
            "company": {
                "display_name": "company_name"
            },
            "category": {
                "label": "category_label",
                "tag": "category_tag"
            },
            "location": {
                "display_name": "location_name",
                "area": "location_area"
            }
        }

        for source, fields in nested_fields.items():

            # Create a missing source column so extraction can proceed.
            if source not in df.columns:
                df[source] = None

            for key, target in fields.items():
                # Extract the nested value only when the source is a dictionary.
                df[target] = df[source].map(
                    lambda value: value.get(key)
                    if isinstance(value, dict)
                    else None
                )

        return df.drop(columns=list(nested_fields))

    @staticmethod
    def _normalize_job_id(value: Any) -> str | None:
        """Normalize valid job identifiers to strings."""

        if isinstance(value, str):
            value = value.strip()
            return value or None

        if isinstance(value, (int, np.integer)) and not isinstance(value, (bool, np.bool_)):
            return str(value)

        if isinstance(value, (float, np.floating)):
            if np.isfinite(value) and value.is_integer():
                return str(int(value))

        return None

    def clean_text_fields(
        self, df: pd.DataFrame
    ) -> pd.DataFrame:
        """
        Remove unnecessary whitespace from text fields.
        """

        # Preserve numeric job identifiers as strings.
        df["id"] = df["id"].map(self._normalize_job_id)
            

        for column in self.TEXT_COLUMNS:

            if column not in df.columns:
                df[column] = None

            df[column] = (
                df[column]
                .where(df[column].map(lambda value: isinstance(value, str)))
                .astype("string")
                .str.split()
                .str.join(" ")
                .replace("", pd.NA)
            )

        df["search_country"] = df["search_country"].str.lower()
        df["search_role"] = df["search_role"].str.lower()

        return df

    def convert_data_types(
        self, df: pd.DataFrame
    ) -> pd.DataFrame:
        """
        Convert salaries, coordinates, dates and flags.
        """

        for column in ["salary_min", "salary_max"]:

            if column not in df.columns:
                df[column] = None

            # Preserve original values to distinguish missing from invalid salaries.
            # Treat blank salaries as missing values.
            original = df[column].replace(
                r"^\s*$",
                pd.NA,
                regex=True,
            )

            df[column] = pd.to_numeric(
                original,
                errors="coerce"
            )

            # Missing salaries are allowed; malformed ones are flagged.
            df[f"_invalid_{column}"] = (
                original.notna() & df[column].isna()
            )

        for column in ["latitude", "longitude"]:

            if column not in df.columns:
                df[column] = None

            df[column] = pd.to_numeric(
                df[column],
                errors="coerce"
            )

        for column in ["created", "ingested_at"]:
            df[column] = pd.to_datetime(
                df[column],
                format="ISO8601",
                errors="coerce",
                utc=True
            )

        if "salary_is_predicted" not in df.columns:
            df["salary_is_predicted"] = None

        # Convert Adzuna's 1/0 flags to nullable Boolean values.
        df["salary_is_predicted"] = (
            df["salary_is_predicted"]
            .map({
                "1": True,
                "0": False,
                1: True,
                0: False
            })
            .astype("boolean")
        )

        # Keep location areas only when they are lists containing strings.
        df["location_area"] = df["location_area"].map(
            lambda value: value
            if isinstance(value, list)
            and value
            and all(isinstance(item, str) for item in value)
            else None
        )

        return df

    def validate_records(
        self, df: pd.DataFrame
    ) -> pd.DataFrame:
        """
        Reject records that fail essential quality checks.
        """

        valid = df[list(self.REQUIRED_COLUMNS)].notna().all(axis=1)

        rejected = int((~valid).sum())

        if rejected:
            logger.warning(
                "Rejected %s records with missing required fields",
                rejected
            )

        df = df.loc[valid].copy()

        # Log malformed salary values detected during type conversion.
        for column in ["salary_min", "salary_max"]:
            invalid_count = int(df[f"_invalid_{column}"].sum())

            if invalid_count:
                logger.warning(
                    "Found %s malformed values in %s",
                    invalid_count,
                    column
                )

        # Identify negative and non-finite salary values.
        for column in ["salary_min", "salary_max"]:
            invalid_range = (
                df[column].notna()
                & (
                    (df[column] < 0)
                    | ~np.isfinite(df[column])
                )
            )

            invalid_count = int(invalid_range.sum())

            if invalid_count:
                logger.warning(
                    "Found %s invalid salary values in %s",
                    invalid_count,
                    column
                )

            df.loc[invalid_range, column] = np.nan

        # Identify inconsistent salary bounds.
        invalid_salary_range = (
            df["salary_min"].notna()
            & df["salary_max"].notna()
            & (df["salary_min"] > df["salary_max"])
        )

        invalid_count = int(invalid_salary_range.sum())

        if invalid_count:
            logger.warning(
                "Found %s records where salary_min exceeds salary_max",
                invalid_count
            )

        # Set both salary bounds to NaN where the minimum exceeds
        # the maximum, preserving the job without unreliable salary data.
        df.loc[
            invalid_salary_range,
            ["salary_min", "salary_max"]
        ] = np.nan

        # Normalize invalid geographical coordinates.
        for column, minimum, maximum in [
            ("latitude", -90, 90),
            ("longitude", -180, 180)
        ]:
            invalid_coordinates = (
                df[column].notna()
                & ~df[column].between(minimum, maximum)
            )

            invalid_count = int(invalid_coordinates.sum())

            if invalid_count:
                logger.warning(
                    "Found %s out-of-range values in %s",
                    invalid_count,
                    column
                )

            # Replace out-of-range coordinates with NaN while
            # preserving the affected job records.
            df.loc[invalid_coordinates, column] = np.nan

        return df.drop(
            columns=["_invalid_salary_min", "_invalid_salary_max"]
        )

    def create_derived_fields(
            self, df: pd.DataFrame
    ) -> pd.DataFrame:
        """
        Create fields needed for analysis.
        """

        # Give source fields analytical names.
        df = df.rename(
            columns={
                "id": "job_id",
                "search_country": "country_code"
            }
        )

        # Calendar attributes are derived from UTC-normalised timestamps.

        # Create a YYYYMMDD date key.
        df["date_key"] = (
            df["created"].dt.strftime("%Y%m%d").astype(int)
        )

        df["full_date"] = df["created"].dt.date
        df["year"] = df["created"].dt.year
        df["quarter"] = df["created"].dt.quarter
        df["month"] = df["created"].dt.month
        df["day"] = df["created"].dt.day
        df["day_of_week"] = df["created"].dt.day_name()

        return df

    def split_schema_tables(
        self, df: pd.DataFrame
    ) -> dict[str, pd.DataFrame]:
        """
        Prepare dimension, fact and search-match datasets.
        """

        # Preserve distinct searches returning each advertisement.
        matches = (
            df[["job_id", "country_code", "search_role"]]
            .drop_duplicates()
            .copy()
        )

        # Keep the latest copy of each job within this batch.
        jobs = (
            df.sort_values(
                "ingested_at",
                kind="stable",
                na_position="first"
            )
            .drop_duplicates(
                subset=["country_code", "job_id"],
                keep="last"
            )
            .copy()
        )

        # Build a unique company dimension.
        dim_company = (
            jobs[["company_name"]]
            .dropna()
            .drop_duplicates()
            .copy()
        )

        # Prepare location attributes.
        dim_location = (
            jobs[
                [
                    "country_code",
                    "location_name",
                    "latitude",
                    "longitude",
                    "location_area"
                ]
            ]
            .dropna(subset=["location_name"])
            .copy()
        )

        # Prefer records with more complete coordinates.
        dim_location["_coordinate_count"] = (
            dim_location[["latitude", "longitude"]]
            .notna()
            .sum(axis=1)
        )

        # Prefer records with location area present.
        dim_location["_has_location_area"] = (
            dim_location["location_area"]
            .notna()
        )

        # Keep one location per country/name combination.
        dim_location = (
            dim_location.sort_values(
                ["_coordinate_count", "_has_location_area"],
                ascending=False,
                kind="stable"
            )
            .drop_duplicates(
                subset=["country_code", "location_name"],
                keep="first"
            )
            .drop(columns=["_coordinate_count", "_has_location_area"])
            .copy()
        )

        # Create the date dimension.
        dim_date = (
            jobs[
                [
                    "date_key",
                    "full_date",
                    "year",
                    "quarter",
                    "month",
                    "day",
                    "day_of_week"
                ]
            ]
            .drop_duplicates(subset=["date_key"])
            .copy()
        )

        # Select advertisement fields for the fact table.
        fact_jobs = (
            jobs[
                [
                    "job_id",
                    "country_code",
                    "company_name",
                    "location_name",
                    "date_key",
                    "title",
                    "description",
                    "category_label",
                    "category_tag",
                    "salary_min",
                    "salary_max",
                    "salary_is_predicted",
                    "contract_type",
                    "contract_time",
                    "redirect_url",
                    "adref",
                    "created",
                    "ingested_at"
                ]
            ]
            .rename(columns={"created": "created_at"})
            .copy()
        )

        return {
            "dim_company": dim_company.reset_index(drop=True),
            "dim_location": dim_location.reset_index(drop=True),
            "dim_date": dim_date.reset_index(drop=True),
            "fact_jobs": fact_jobs.reset_index(drop=True),
            "job_search_matches": matches.reset_index(drop=True)
        }

    def transform(
            self, jobs: list[dict[str, Any]]
    ) -> dict[str, pd.DataFrame]:
        """
        Orchestrate the complete transformation process.
        """

        logger.info("Starting Adzuna transformation...")

        df = self.create_dataframe(jobs)

        logger.info("Raw records: %s", len(df))

        df = self.flatten_nested_fields(df)
        df = self.clean_text_fields(df)
        df = self.convert_data_types(df)
        df = self.validate_records(df)

        if df.empty:
            raise ValueError("No valid job records remain")

        logger.info("Final record count: %s", len(df))

        df = self.create_derived_fields(df)

        tables = self.split_schema_tables(df)

        for name, table in tables.items():
            logger.info("%s: %s rows", name, len(table))

        logger.info("Transformation successfully completed")

        return tables
