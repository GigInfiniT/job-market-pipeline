import logging
from datetime import date, datetime

import pandas as pd
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL

from job_market_pipeline.config.settings import get_settings


logger = logging.getLogger(__name__)


class PostgresLoader:
    BATCH_SIZE = 500

    REQUIRED_TABLES = (
        "dim_company",
        "dim_location",
        "dim_date",
        "fact_jobs",
        "job_search_matches"
    )

    REQUIRED_COLUMNS = {
        "dim_company": {"company_name"},
        "dim_location": {
            "country_code", "location_name", "latitude",
            "longitude", "location_area"
        },
        "dim_date": {
            "date_key", "full_date", "year", "quarter",
            "month", "day", "day_of_week"
        },
        "fact_jobs": {
            "country_code", "job_id", "company_name",
            "location_name", "date_key", "title", "description",
            "category_label", "category_tag", "salary_min",
            "salary_max", "salary_is_predicted", "contract_type",
            "contract_time", "redirect_url", "adref",
            "created_at", "ingested_at"
        },
        "job_search_matches": {
            "country_code", "job_id", "search_role"
        }
    }

    def __init__(self):
        settings = get_settings()

        database_url = URL.create(
            drivername="postgresql+psycopg",
            username=settings.db_user,
            password=settings.db_password,
            host=settings.db_host,
            port=settings.db_port,
            database=settings.db_name
        )

        self.engine = create_engine(database_url, pool_pre_ping=True)

    @staticmethod
    def clean_value(value):
        if value is None:
            return None

        if isinstance(value, (list, dict)):
            return value

        if isinstance(value, pd.Timestamp):
            return None if pd.isna(value) else value.to_pydatetime()

        if not pd.api.types.is_scalar(value):
            raise TypeError(f"Unexpected value type: {type(value).__name__}")

        if pd.isna(value):
            return None

        if isinstance(value, (date, datetime)):
            return value

        return value.item() if hasattr(value, "item") else value

    def record_batches(self, df):
        for start in range(0, len(df), self.BATCH_SIZE):
            batch = df.iloc[start:start + self.BATCH_SIZE]

            yield [
                {
                    column: self.clean_value(value)
                    for column, value in zip(df.columns, row)
                }
                for row in batch.itertuples(index=False, name=None)
            ]

    def load_companies(self, connection, df):
        if df.empty:
            logger.info("No company records to load")
            return

        query = text("""
            INSERT INTO dim_company (company_name)
            VALUES (:company_name)
            ON CONFLICT (company_name) DO NOTHING
        """)

        for batch in self.record_batches(df):
            connection.execute(query, batch)

        logger.info("Processed %s companies", len(df))

    def load_locations(self, connection, df):
        if df.empty:
            logger.info("No location records to load")
            return

        query = text("""
            INSERT INTO dim_location (
                country_code,
                location_name,
                latitude,
                longitude,
                location_area
            )
            VALUES (
                :country_code,
                :location_name,
                :latitude,
                :longitude,
                CAST(:location_area AS text[])
            )
            ON CONFLICT (country_code, location_name) DO NOTHING
        """)

        for batch in self.record_batches(df):
            connection.execute(query, batch)

        logger.info("Processed %s locations", len(df))

    def load_dates(self, connection, df):
        if df.empty:
            logger.info("No date records to load")
            return

        query = text("""
            INSERT INTO dim_date (
                date_key,
                full_date,
                year,
                quarter,
                month,
                day,
                day_of_week
            )
            VALUES (
                :date_key,
                :full_date,
                :year,
                :quarter,
                :month,
                :day,
                :day_of_week
            )
            ON CONFLICT (date_key) DO NOTHING
        """)

        for batch in self.record_batches(df):
            connection.execute(query, batch)

        logger.info("Processed %s dates", len(df))

    @staticmethod
    def get_company_ids(connection, df):
        names = df["company_name"].dropna().unique().tolist()

        if not names:
            return {}

        query = text("""
            SELECT company_name, company_id
            FROM dim_company
            WHERE company_name = ANY(CAST(:names AS text[]))
        """)

        result = connection.execute(query, {"names": names})

        return {
            row["company_name"]: row["company_id"]
            for row in result.mappings()
        }

    @staticmethod
    def get_location_ids(connection, df):
        locations = (
            df[["country_code", "location_name"]]
            .dropna()
            .drop_duplicates()
        )

        if locations.empty:
            return {}

        countries = locations["country_code"].tolist()
        names = locations["location_name"].tolist()

        query = text("""
            SELECT l.country_code, l.location_name, l.location_id
            FROM dim_location AS l
            JOIN unnest(
                CAST(:countries AS text[]),
                CAST(:names AS text[])
            ) AS requested(country_code, location_name)
                ON l.country_code = requested.country_code
               AND l.location_name = requested.location_name
        """)

        result = connection.execute(
            query,
            {
                "countries": countries,
                "names": names
            }
        )

        return {
            (row["country_code"], row["location_name"]): row["location_id"]
            for row in result.mappings()
        }

    def load_jobs(self, connection, df):
        if df.empty:
            logger.info("No job records to load")
            return

        company_ids = self.get_company_ids(connection, df)
        location_ids = self.get_location_ids(connection, df)

        query = text("""
            INSERT INTO fact_jobs (
                country_code,
                job_id,
                company_id,
                location_id,
                date_key,
                title,
                description,
                category_label,
                category_tag,
                salary_min,
                salary_max,
                salary_is_predicted,
                contract_type,
                contract_time,
                redirect_url,
                adref,
                created_at,
                ingested_at
            )
            VALUES (
                :country_code,
                :job_id,
                :company_id,
                :location_id,
                :date_key,
                :title,
                :description,
                :category_label,
                :category_tag,
                :salary_min,
                :salary_max,
                :salary_is_predicted,
                :contract_type,
                :contract_time,
                :redirect_url,
                :adref,
                :created_at,
                :ingested_at
            )
            ON CONFLICT (country_code, job_id)
            DO UPDATE SET
                company_id = EXCLUDED.company_id,
                location_id = EXCLUDED.location_id,
                date_key = EXCLUDED.date_key,
                title = EXCLUDED.title,
                description = EXCLUDED.description,
                category_label = EXCLUDED.category_label,
                category_tag = EXCLUDED.category_tag,
                salary_min = EXCLUDED.salary_min,
                salary_max = EXCLUDED.salary_max,
                salary_is_predicted = EXCLUDED.salary_is_predicted,
                contract_type = EXCLUDED.contract_type,
                contract_time = EXCLUDED.contract_time,
                redirect_url = EXCLUDED.redirect_url,
                adref = EXCLUDED.adref,
                created_at = EXCLUDED.created_at,
                ingested_at = EXCLUDED.ingested_at
            WHERE EXCLUDED.ingested_at > fact_jobs.ingested_at
        """)

        for batch in self.record_batches(df):
            records = []

            for job in batch:
                company_name = job.pop("company_name")
                location_name = job.pop("location_name")
                country_code = job["country_code"]

                company_id = None
                location_id = None

                if company_name is not None:
                    company_id = company_ids.get(company_name)

                    if company_id is None:
                        raise ValueError(
                            f"Company not found: {company_name}"
                        )

                if location_name is not None:
                    location_id = location_ids.get(
                        (country_code, location_name)
                    )

                    if location_id is None:
                        raise ValueError(
                            f"Location not found: {country_code}, {location_name}"
                        )

                job["company_id"] = company_id
                job["location_id"] = location_id
                records.append(job)

            connection.execute(query, records)

        logger.info("Processed %s jobs", len(df))

    def load_search_matches(self, connection, df):
        if df.empty:
            logger.info("No search matches to load")
            return

        query = text("""
            INSERT INTO job_search_matches (
                country_code,
                job_id,
                search_role
            )
            VALUES (
                :country_code,
                :job_id,
                :search_role
            )
            ON CONFLICT (country_code, job_id, search_role)
            DO NOTHING
        """)

        for batch in self.record_batches(df):
            connection.execute(query, batch)

        logger.info("Processed %s search matches", len(df))

    def load(self, tables):
        missing = set(self.REQUIRED_TABLES) - set(tables)

        if missing:
            raise ValueError(f"Missing tables: {sorted(missing)}")

        for name in self.REQUIRED_TABLES:
            df = tables[name]

            if not isinstance(df, pd.DataFrame):
                raise TypeError(f"{name} must be a DataFrame")

            missing_columns = self.REQUIRED_COLUMNS[name] - set(df.columns)

            if missing_columns:
                raise ValueError(
                    f"{name} is missing columns: {sorted(missing_columns)}"
                )

        try:
            with self.engine.begin() as connection:
                self.load_companies(connection, tables["dim_company"])
                self.load_locations(connection, tables["dim_location"])
                self.load_dates(connection, tables["dim_date"])
                self.load_jobs(connection, tables["fact_jobs"])
                self.load_search_matches(
                    connection, tables["job_search_matches"]
                )

        except Exception:
            logger.exception("PostgreSQL load failed")
            raise

        logger.info("PostgreSQL load completed successfully")

    def close(self):
        self.engine.dispose()
