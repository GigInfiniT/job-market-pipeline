# Job Market Data Pipeline

A Python data pipeline that extracts job advertisements from the Adzuna API, transforms the responses into structured datasets, and loads them into PostgreSQL.

The project focuses on reliable ingestion, data validation, relational modeling, and repeatable execution across multiple countries and job roles.

## Tech Stack

Python, Pandas, PostgreSQL, SQLAlchemy, Psycopg, Pydantic Settings, PyArrow, Pytest

## Architecture

```text
                 Adzuna API
                     |
                     v
                API Client
             (Requests, Retries)
                     |
                     v
                 Extraction
          (Countries, Roles, Pages)
                     |
                     v
                   JSONL
              (Raw Records)
                     |
                     v
               Transformation
        (Pandas, Cleaning, Validation)
                     |
                     v
                  Parquet
           (Five Structured Tables)
                     |
                     v
              PostgreSQL Loader
            (Atomic Transactions)
                     |
                     v
                 PostgreSQL
                     |
          +----------+----------+
          |          |          |
      Dimensions  Fact Jobs  Search Matches
```

Intermediate files are stored locally between stages and removed after a successful database load.

### Data Model

The PostgreSQL schema contains five tables:

| Table | Purpose |
|---|---|
| `dim_company` | Company information |
| `dim_location` | Job location information |
| `dim_date` | Dates associated with job postings |
| `fact_jobs` | Job advertisements and their attributes |
| `job_search_matches` | Search criteria associated with retrieved jobs |

Search matches are stored separately because a job can appear in multiple searches.

## Engineering Decisions

- **JSONL:** Preserves extracted API records between extraction and transformation without requiring additional database storage.
- **Parquet:** Stores transformed tables in a columnar format before loading into PostgreSQL.
- **SQLAlchemy:** Manages database connections and transactional loading.
- **Pydantic Settings:** Centralizes and validates application configuration, allowing credentials and database settings to be supplied through environment variables.
- **PostgreSQL:** Uses constraints and timestamp-aware conflict handling to support idempotent writes and prevent older ingestions from overwriting newer records.
- **Run IDs:** Associate intermediate files with individual executions, allowing completed stages to be reused during retries.

## Setup

### 1. Clone the repository

```bash
git clone https://github.com/GigInfiniT/job-market-pipeline.git
cd job-market-pipeline
```

### 2. Create a virtual environment

```bash
python3 -m venv .venv
source .venv/bin/activate
```

### 3. Install dependencies and the project package

```bash
python -m pip install -r requirements.txt
python -m pip install -e .
```

The project uses a `src` layout and is installed in editable mode using `pyproject.toml`.

### 4. Configure environment variables

Copy `.env.example` to `.env` and provide your Adzuna API credentials and PostgreSQL connection settings.

```bash
cp .env.example .env
```

Create the PostgreSQL database and initialize its tables using `sql/schema.sql`.

## Running the Pipeline

Run the complete pipeline:

```bash
python -m job_market_pipeline.main run
```

The pipeline can also be executed in separate stages.

**Extract**

```bash
python -m job_market_pipeline.main extract
```

Extraction generates a run ID and saves the retrieved records as JSONL.

**Transform**

```bash
python -m job_market_pipeline.main transform --run-id <run_id>
```

**Load**

```bash
python -m job_market_pipeline.main load --run-id <run_id>
```

Use the same run ID for all three stages.

Extraction parameters, including countries, roles, results per page, and maximum pages, are currently configured in `main.py`.

## Reliability and Data Quality

The pipeline includes:

- Retry handling for transient API failures.
- Configurable pagination limits to control extraction volume.
- Validation of required fields and normalization of inconsistent values.
- Deduplication of overlapping job records.
- Idempotent database writes with timestamp-aware conflict handling.
- Atomic database transactions with rollback on failure.
- Intermediate JSONL and Parquet storage between stages.

Completed JSONL snapshots and Parquet datasets can be reused when rerunning the corresponding pipeline stages with the same run ID. An interrupted extraction is restarted rather than resumed page by page. Intermediate files are removed after a successful database load.

## Testing

The project includes unit and PostgreSQL integration tests covering extraction, transformation, intermediate storage, and loading.

Before running the tests, create a dedicated PostgreSQL database named `job_market_test` and initialize its schema using `sql/schema.sql`.

Run the test suite:

```bash
DB_NAME=job_market_test python -m pytest -q
```

The integration tests verify the database name and reject connections to databases other than `job_market_test`.

The pipeline has also been tested end-to-end against the live Adzuna API, including extraction, transformation, PostgreSQL loading, and intermediate-file cleanup.

## Limitations

- Search terms do not reliably identify experience levels. More accurate classification would require additional processing of job descriptions.
- Salary comparisons require normalization of currencies, pay periods, and regional differences. Missing salary information also limits comparisons.
- API coverage and returned results depend on Adzuna's availability and search behavior.
- Intermediate storage is local. Execution across separate containers or machines would require shared storage.

## Planned Improvements

- Containerize the pipeline using Docker.
- Orchestrate extraction, transformation, and loading as separate tasks using Apache Airflow.