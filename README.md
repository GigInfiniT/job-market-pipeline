# Job Market Data Pipeline

A Python ETL pipeline that collects job advertisements from the Adzuna API across multiple countries and search roles, transforms the records with Pandas, and loads them into PostgreSQL.

The pipeline uses Docker Compose to manage its services and Apache Airflow to orchestrate the workflow. It includes API retries, data validation, deduplication across overlapping searches, and idempotent database loading.

## Tech Stack

Python, Pandas, PostgreSQL, SQLAlchemy, Psycopg, PyArrow, Pydantic Settings, Docker, Apache Airflow, Pytest.

## Architecture

```text
                         Adzuna API
                             |
                             v
                         API Client
                    (Requests, Retries)
                             |
                             v
                          Extract
                 (Countries, Roles, Pages)
                             |
                             v
                           JSONL
                        (Raw Data)
                             |
                             v
                         Transform
                    (Pandas, Validation)
                             |
                             v
                          Parquet
                    (Five Datasets)
                             |
                             v
                           Load
                   (Atomic Transactions)
                             |
                             v
                         PostgreSQL
                             |
                  +----------+----------+
                  |          |          |
              Dimensions  Fact Jobs  Search Matches
```

Airflow runs the three stages in sequence:

```text
extract >> transform >> load
```

JSONL and Parquet files are stored in a shared Docker volume. Each stage accesses its intermediate files using a common run ID, rather than passing job records through Airflow XCom.

### Data Model

The PostgreSQL database contains five tables:

| Table | Purpose |
| --- | --- |
| `dim_company` | Company information |
| `dim_location` | Job location information |
| `dim_date` | Dates associated with job postings |
| `fact_jobs` | Job advertisements and their attributes |
| `job_search_matches` | Search criteria associated with retrieved jobs |

A job can appear in multiple searches. Search matches are stored separately to preserve those relationships without duplicating job records.

## Design Decisions

**Intermediate storage:** Raw responses are written to JSONL, while transformed tables are stored as Parquet files. This separates the pipeline stages. Existing intermediate files can be reused when rerunning a later stage, provided the files for that run are still available.

**Deduplication and idempotency:** Overlapping searches can return the same advertisement. The loader uses database constraints and conflict handling to prevent duplicate jobs. Timestamp-aware updates prevent older ingestions from overwriting newer records.

**Transactions:** Database writes are performed within atomic transactions. If loading fails, the transaction is rolled back.

**Orchestration:** Airflow manages task dependencies and retries. Each task has two retries with a five-minute delay. The DAG is currently triggered manually.

**Containerization:** PostgreSQL and Airflow run through Docker Compose. The application has a separate Docker image and is also installed in an isolated Python environment within the Airflow image.

## Setup

### Prerequisites

- Git
- Docker and Docker Compose
- Adzuna API credentials

Python 3 is also required for standalone execution and local testing.

### 1. Clone the Repository

```bash
git clone https://github.com/GigInfiniT/job-market-pipeline.git
cd job-market-pipeline
```

### 2. Configure Environment Variables

```bash
cp .env.example .env
```

Open `.env` and supply your Adzuna API credentials and database passwords.

The `.env` file is excluded from version control.

### 3. Build the Docker Images

```bash
docker build -t adzuna-pipeline:local .
docker compose build
```

The first command builds the standalone pipeline image. The second builds the Airflow image.

### 4. Start the Services

```bash
docker compose up -d
```

This starts PostgreSQL, initializes shared storage permissions, and starts Airflow.

Check the services:

```bash
docker compose ps
```

The standalone pipeline service uses a Compose profile and is not started by default.

### 5. Initialize the Database

Create the application tables:

```bash
docker compose exec -T postgres psql -v ON_ERROR_STOP=1 -U job_market_admin -d job_market < sql/schema.sql
```

The PostgreSQL initialization script creates the separate Airflow database and user automatically when the PostgreSQL volume is first initialized.

### 6. Run the Pipeline in Airflow

Open the Airflow interface:

`http://localhost:8080`

Retrieve the generated login credentials:

```bash
docker compose exec airflow cat /opt/airflow/simple_auth_manager_passwords.json.generated
```

Sign in and locate the DAG:

```text
adzuna_job_market_pipeline
```

Enable it if necessary and trigger a run.

Airflow executes `extract`, `transform`, and `load` in order. Intermediate files are removed after a successful database load.

The DAG currently uses `schedule=None`, so runs must be triggered manually.

### 7. Stop the Services

```bash
docker compose down
```

The PostgreSQL and intermediate-storage Docker volumes are preserved.

## Running Without Airflow

The pipeline can run independently of Airflow, either through Docker Compose or directly from Python.

### Option 1: Docker Compose

Build the standalone application image:

```bash
docker build -t adzuna-pipeline:local .
```

Ensure the environment variables are configured and the PostgreSQL application schema has been initialized as described in the Setup section.

Run the complete pipeline:

```bash
docker compose run --rm pipeline python -m job_market_pipeline.main run
```

Docker Compose starts the required services, and the application runs inside its own container with its dependencies already installed.

Airflow is not required.

### Option 2: Local Python

For local development, create a virtual environment and install the application:

```bash
python3 -m venv .venv
source .venv/bin/activate

python -m pip install -r requirements.txt
python -m pip install -e .
```

Ensure `.env` contains valid PostgreSQL connection settings and the database schema has been initialized.

When running Python directly on your computer, use `DB_HOST=localhost`. Inside Docker, the database hostname is `postgres`.

Run the complete pipeline:

```bash
python -m job_market_pipeline.main run
```

### Run Individual Stages

The application also supports running each stage separately.

**Extract:**

```bash
python -m job_market_pipeline.main extract
```

**Transform:**

```bash
python -m job_market_pipeline.main transform --run-id <run_id>
```

**Load:**

```bash
python -m job_market_pipeline.main load --run-id <run_id>
```

Use the same run ID for all three stages.

These commands can be executed locally or inside the standalone application container.

Extraction parameters, including countries, roles, results per page, and maximum pages, are currently configured in `main.py`.

## Testing

The project includes unit and PostgreSQL integration tests covering extraction, transformation, intermediate storage, and loading.

Integration tests use a synthetic dataset at `tests/fixtures/sample_jobs.jsonl`. It contains 55 records representing 50 unique advertisements, including overlapping searches and inconsistent values.

### 1. Start PostgreSQL

```bash
docker compose up -d postgres
```

### 2. Create the Test Database

```bash
docker compose exec postgres psql -U job_market_admin -d postgres -c "CREATE DATABASE job_market_test;"
```

This step is required only once when setting up a new test environment. Skip it if `job_market_test` already exists.

### 3. Initialize the Test Schema

```bash
docker compose exec -T postgres psql -v ON_ERROR_STOP=1 -U job_market_admin -d job_market_test < sql/schema.sql
```

### 4. Run the Tests

With the Python environment activated:

```bash
DB_NAME=job_market_test pytest -q
```

Latest test result:

```text
133 passed in 2.19s
```

The integration tests check the connected database name and reject connections to databases other than `job_market_test`.

### End-to-End Run

The Dockerized pipeline has also been tested against the live Adzuna API through Airflow.

One completed run loaded:

| Metric | Records |
| --- | --- |
| Unique job advertisements | 2,701 |
| Job-search matches | 2,752 |

The difference comes from advertisements appearing in multiple searches.

## Limitations

- Search terms do not reliably identify experience levels. More accurate classification would require processing job descriptions.
- Salary comparisons require currency and pay-period normalization. Missing salary information also limits comparisons.
- Results depend on Adzuna's API availability and search coverage.
- Intermediate storage uses a shared Docker volume rather than external object storage.
- The Airflow DAG is currently configured for manual execution.