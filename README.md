# Job Market Data Pipeline

## Table of Contents

| Section | Description |
|---|---|
| [Project Overview](#project-overview) | Project purpose and objectives |
| [Tech Stack](#tech-stack) | Technologies used |
| [Architecture](#architecture) | Pipeline components and data flow |
| [Airflow Orchestration](#airflow-orchestration) | DAG execution and task management |
| [Data Model](#data-model) | PostgreSQL database structure |
| [Sample Analytical Queries](#sample-analytical-queries) | Example SQL queries demonstrating analytical use cases |
| [Design Decisions](#design-decisions) | Key engineering decisions |
| [Data Source and Acknowledgement](#data-source-and-acknowledgement) | Data source and attribution |
| [AI-Assisted Development](#ai-assisted-development) | Use of AI during development |
| [Project Validation](#project-validation) | Testing and validation coverage |
| [Limitations](#limitations) | Current project limitations |
| [Setup and Execution](#setup-and-execution) | Build and run using Airflow |
| [Testing](#testing) | Run the automated test suite |
| [Stopping the Services](#stopping-the-services) | Shut down the Docker services |
| [Running Without Airflow](#running-without-airflow) | Execute the pipeline directly |


## Project Overview

This project is an end-to-end job market ETL pipeline that collects job listing data from the Adzuna API, processes and validates the extracted records, and loads the resulting datasets into a PostgreSQL database.

The pipeline addresses the challenge of turning raw, semi-structured API responses into structured, reliable and queryable data.

It automates data extraction across multiple countries and job roles, transforms the collected records into analytical datasets, and organizes them into relational tables for downstream analysis.

The resulting database supports exploration of job market trends, company hiring activity, geographical distribution of opportunities, and keyword-based job search analysis.

## Tech Stack

Python, Requests, Pandas, PostgreSQL, SQLAlchemy, Psycopg, PyArrow, Pydantic Settings, Docker, Apache Airflow, Pytest.

## Architecture

The architecture diagram illustrates the pipeline components, data flow, intermediate storage and orchestration.

![Job Market ETL Architecture](docs/images/architecture.png)

Airflow executes the three stages in sequence:

```text
extract >> transform >> load
```

JSONL and Parquet files are stored in a shared Docker volume. Each stage accesses its intermediate files using a common run ID, rather than passing job records through Airflow XCom.

The intermediate files are removed after a successful database load.

## Airflow Orchestration

Apache Airflow manages task dependencies, execution and retries through a Directed Acyclic Graph (DAG).

The DAG currently uses `schedule=None`, meaning pipeline runs are triggered manually.

Each task is configured with two retries and a five-minute delay between attempts.

The pipeline's search scope and pagination settings are controlled through environment variables, allowing extraction behaviour to be adjusted without modifying the DAG.

**DAG Overview**

![Airflow DAG](docs/images/airflow-dag.png)

**Task Execution**

![Airflow Task Instance](docs/images/airflow-task-instance.png)

## Data Model

The PostgreSQL database contains five tables organised into dimension, fact and search-match datasets.

![Job Market Database ERD](docs/images/erd.png)

| Table | Purpose |
|---|---|
| `dim_company` | Company information |
| `dim_location` | Job location information |
| `dim_date` | Dates associated with job postings |
| `fact_jobs` | Job advertisements and their attributes |
| `job_search_matches` | Search criteria associated with retrieved jobs |

A job can appear in multiple searches. Search matches are stored separately to preserve those relationships without duplicating job records.


## Sample Analytical Queries

The following SQL queries demonstrate how the PostgreSQL database can be used to explore job market trends, company hiring activity, geographical distribution and data completeness.

<details>
<summary><strong>Click to expand sample analytical queries</strong></summary>

### 1. Job distribution by country and search role

Counts distinct jobs matching each search role in each country.

```sql
SELECT
    f.country_code,
    m.search_role,
    COUNT(DISTINCT f.job_id) AS total_jobs
FROM fact_jobs AS f
JOIN job_search_matches AS m
    ON f.country_code = m.country_code
    AND f.job_id = m.job_id
GROUP BY
    f.country_code,
    m.search_role
ORDER BY
    f.country_code,
    total_jobs DESC;
```

### 2. Top 10 companies by number of job postings

```sql
SELECT
    c.company_name,
    COUNT(DISTINCT (f.country_code, f.job_id)) AS total_jobs
FROM fact_jobs AS f
JOIN dim_company AS c
    ON f.company_id = c.company_id
GROUP BY
    c.company_id,
    c.company_name
ORDER BY
    total_jobs DESC
LIMIT 10;
```

### 3. Total unique job postings by country

```sql
SELECT
    country_code,
    COUNT(DISTINCT job_id) AS total_jobs
FROM fact_jobs
GROUP BY
    country_code
ORDER BY
    total_jobs DESC;
```

### 4. Job postings by contract type and country

```sql
SELECT
    country_code,
    contract_type,
    COUNT(*) AS total_jobs
FROM fact_jobs
GROUP BY
    country_code,
    contract_type
ORDER BY
    country_code,
    total_jobs DESC;
```

### 5. Completeness of contract type data by country

```sql
SELECT
    country_code,
    COUNT(*) AS total_jobs,
    COUNT(contract_type) AS jobs_with_contract_type,
    COUNT(*) - COUNT(contract_type) AS missing_contract_type,
    ROUND(
        100.0 * COUNT(*) FILTER (WHERE contract_type IS NULL)
        / COUNT(*),
        2
    ) AS missing_percentage
FROM fact_jobs
GROUP BY country_code
ORDER BY country_code;
```

</details>

## Design Decisions

**Intermediate storage**

Extracted job records are written to JSONL, while transformed datasets are stored as Parquet files.

This separates the pipeline stages and allows intermediate results to be inspected or reused when rerunning a later stage, provided the files for that run are still available.

**Deduplication and idempotency**

Overlapping searches can return the same advertisement. The loader uses database constraints and conflict handling to prevent duplicate jobs.

Timestamp-aware updates prevent older ingestions from overwriting newer records.

**Transactions**

Database writes are performed within atomic transactions. If loading fails, the transaction is rolled back, preventing partially committed loading operations.

**Containerization**

Docker Compose manages PostgreSQL, the standalone pipeline and Airflow services. The standalone pipeline and Airflow are built as separate Docker images using their respective Dockerfiles. The standalone image packages the application and its dependencies for automated testing and direct CLI execution, while the Airflow image installs the pipeline in a dedicated Python virtual environment, isolating its dependencies from Airflow's own environment.

## Data Source and Acknowledgement

Job advertisement data is sourced from [The Adzuna API](https://developer.adzuna.com/).

Adzuna is acknowledged as the source of the job listing data used in this project.

This is an independent portfolio project and is not affiliated with, sponsored by, or endorsed by Adzuna.

## AI-Assisted Development

AI tools were used as development assistants throughout the project, supporting implementation, debugging, technical exploration and documentation.

AI-generated suggestions were reviewed, evaluated against project requirements, adapted and tested during development. Final integration, engineering decisions and pipeline verification remained my responsibility.

## Project Validation

The project includes unit and PostgreSQL integration tests covering the API client, extraction, transformation, intermediate storage and database loading.

Integration tests use a synthetic dataset at `tests/fixtures/sample_jobs.jsonl`. It contains 55 records representing 50 unique advertisements, including overlapping searches and inconsistent values.

The integration tests also verify database isolation by checking the connected database name and rejecting connections to databases other than `job_market_test`.

## Limitations

- Search terms do not reliably identify experience levels. More accurate classification would require processing job descriptions.
- Salary comparisons require currency and pay-period normalization. Missing salary information also limits comparisons.
- Results depend on Adzuna's API availability and search coverage.
- Intermediate storage uses a shared Docker volume rather than external object storage.
- The Airflow DAG is currently configured for manual execution.

---

## Setup and Execution

<details>
<summary><strong>Click to expand setup instructions</strong></summary>

Follow these steps in order to build and run the pipeline using Docker Compose and Apache Airflow.

### 1. Prerequisites

Before starting, make sure you have installed:

- [Git](https://git-scm.com/)
- [Docker Desktop](https://www.docker.com/products/docker-desktop/) with Docker Compose
- An [Adzuna Developer account](https://developer.adzuna.com/) with an Application ID and API Key

Open Docker Desktop and ensure it is running before proceeding.

### 2. Clone the repository

Open a terminal and navigate to the directory where you want to keep the project.

Clone the repository:

```bash
git clone https://github.com/GigInfiniT/job-market-pipeline.git
```

Enter the project directory:

```bash
cd job-market-pipeline
```

All commands in the remaining instructions should be run from this project directory.

### 3. Configure environment variables

The project uses a `.env` file to store API credentials and database settings.

Create your `.env` file from the supplied example:

```bash
cp .env.example .env
```

Open the newly created `.env` file in a text editor.

Find the following variables and provide your own values:

```env
ADZUNA_APP_ID=your_adzuna_app_id
ADZUNA_APP_KEY=your_adzuna_app_key

DB_PASSWORD=your_database_password
POSTGRES_PASSWORD=your_database_password
AIRFLOW_DB_PASSWORD=your_airflow_database_password
```

Replace the placeholder values with your actual credentials.

**Important database settings:**

- `DB_PASSWORD` and `POSTGRES_PASSWORD` must contain the same password. They are used to configure access to the application database.
- `AIRFLOW_DB_PASSWORD` is a separate password used by Airflow to access its metadata database.

Leave the other database settings as provided in `.env.example`, unless you have a specific reason to change them.

**Optional search settings:**

You can customize the job search scope using `COUNTRIES`, `ROLES`, `RESULTS_PER_PAGE`, and `MAX_PAGES` in `.env`.

`COUNTRIES` and `ROLES` accept either comma-separated values or JSON arrays.

For example:

```env
COUNTRIES=gb, us, ca
ROLES=data engineer, data analyst, analytics engineer
RESULTS_PER_PAGE=50
MAX_PAGES=5
```

Alternatively, you can use JSON arrays:

```env
COUNTRIES=["gb", "us", "ca"]
ROLES=["data engineer", "data analyst", "analytics engineer"]
RESULTS_PER_PAGE=50
MAX_PAGES=5
```

Save the `.env` file before continuing.

**For initial setup:** Skip the **Applying configuration and code changes** section below. Proceed to Step 4 to build the Docker images, then Step 5 to start the services.

**Applying configuration and code changes**

If you modify the `.env` file, recreate the Airflow container to apply the updated environment variables:

```bash
docker compose up -d --force-recreate airflow
```

An image rebuild is not required for environment variable changes.

If you modify the pipeline's Python source code under `src/`, rebuild the Airflow image and recreate the container:

- **Rebuild the Airflow image**

   ```bash
   docker compose build airflow
   ```

- **Recreate the Airflow container**

   ```bash
   docker compose up -d --force-recreate airflow
   ```

This ensures Airflow uses the updated application code.

**Updating the standalone pipeline image**

If you also want to update the standalone pipeline image after modifying the pipeline's Python source code, rebuild both images using the command in [Step 4: Build the Docker images](#4-build-the-docker-images).

### 4. Build the Docker images

Build both the standalone pipeline and Airflow images:

```bash
docker compose --profile pipeline build
```

This builds two separate images:

- **Standalone pipeline:** Built from the root `Dockerfile`, containing the application and its dependencies.
- **Airflow:** Built from `airflow/Dockerfile`, with Airflow and the pipeline application installed in a dedicated Python environment.

You do not need to install Python or the project dependencies on your computer. Both images contain their respective runtime environments and dependencies.

### 5. Start the project

Start the services:

```bash
docker compose up -d
```

Docker Compose starts the project environment, including:

- **PostgreSQL:** Hosts the application database and Airflow's metadata database.
- **Airflow:** Runs and orchestrates the pipeline.
- **Storage initialisation:** Prepares the shared storage used by the pipeline.

Check the service status:

```bash
docker compose ps
```

Wait until PostgreSQL reports a healthy status and Airflow is running before proceeding.

### 6. Initialise the application database

PostgreSQL hosts two separate databases:

- `airflow_db`, used internally by Airflow.
- `job_market`, used by the job-market pipeline.

The provided PostgreSQL initialisation script creates the Airflow database and its database user when the PostgreSQL data volume is first initialised.

The application database schema must also be created before the first pipeline run.

From the project directory, execute:

```bash
docker compose exec -T postgres psql -v ON_ERROR_STOP=1 -U job_market_admin -d job_market < sql/schema.sql
```

This creates the five application tables:

- `dim_company`
- `dim_location`
- `dim_date`
- `fact_jobs`
- `job_search_matches`

You only need to initialise the schema when setting up a fresh application database.

### 7. Access Airflow

Open your browser and visit:

[**http://localhost:8080**](http://localhost:8080)

Airflow uses generated login credentials.

To retrieve them, run the following command from the project directory:

```bash
docker compose exec airflow cat /opt/airflow/simple_auth_manager_passwords.json.generated
```

The command displays the generated login credentials. The `admin` key identifies the username, and its corresponding value is the password.

Use these credentials to sign in to the Airflow web interface.

### 8. Trigger the pipeline

Once logged in:

1. Locate the DAG named `adzuna_job_market_pipeline`.
2. Open the DAG.
3. Trigger it manually using the **Trigger DAG** control.
4. Open the DAG run and monitor its task progress.

The DAG executes three tasks in sequence:

**Extract**

Connects to the Adzuna API, retrieves job advertisements across the configured countries and search roles, and saves the raw records as JSONL files.

**Transform**

Reads the extracted records, processes and validates them using Pandas, and writes five Parquet datasets.

**Load**

Loads the transformed datasets into PostgreSQL using database transactions.

Wait for all three tasks to finish successfully.

### 9. Verify the pipeline output

In the Airflow interface, confirm that all three tasks show a successful status.

You can also verify that records were loaded into PostgreSQL.

Run:

```bash
docker compose exec postgres psql -U job_market_admin -d job_market
```

At the PostgreSQL prompt, execute:

```sql
SELECT COUNT(*) FROM fact_jobs;
SELECT COUNT(*) FROM job_search_matches;
```

These queries show the number of unique job records and job-search matches loaded into the database.

To exit the PostgreSQL prompt:

```text
\q
```

Your pipeline has now completed an end-to-end execution through Airflow.

</details>

---

## Testing

<details>
<summary><strong>Click to expand test instructions</strong></summary>

The tests use a separate PostgreSQL database so that test operations do not interfere with the main application data.

### 1. Create the test database

Run the following command to create the test database:

```bash
docker compose exec postgres psql -U job_market_admin -d postgres -c "CREATE DATABASE job_market_test;"
```

Run this command only once. If `job_market_test` already exists, skip this step.

### 2. Create the test database schema

Create the required tables in the test database:

```bash
docker compose exec -T postgres psql -v ON_ERROR_STOP=1 -U job_market_admin -d job_market_test < sql/schema.sql
```

### 3. Run the automated tests

Execute the tests using the application's Docker image:

```bash
docker compose run --rm -e DB_HOST=postgres -e DB_NAME=job_market_test pipeline pytest -p no:cacheprovider -q
```

The command runs the test suite inside a temporary container and removes that container after execution. Your PostgreSQL data remains intact.

**Latest verified result: 198 tests passed.**

</details>

---

## Stopping the Services

To stop the running services:

```bash
docker compose down
```

**Note:** Running `docker compose down` removes the containers and network but preserves named volumes, including PostgreSQL data.

---

## Running Without Airflow

<details>
<summary><strong>Click to expand CLI execution instructions</strong></summary>

The standalone pipeline image allows you to execute the ETL application directly through its CLI, without using the Airflow orchestration environment.

### 1. Ensure the application database is available

The standalone pipeline requires PostgreSQL to be running and the `job_market` database schema to be initialised.

Ensure the required environment variables are configured as described in [Step 3: Configure environment variables](#3-configure-environment-variables) under Setup and Execution.

If PostgreSQL is not already running, start it:

```bash
docker compose up -d postgres
```

If this is a fresh application database, expand **Setup and Execution** above and follow **Step 6: Initialise the application database** before proceeding.

### 2. Execute the complete pipeline

Run the pipeline directly using its standalone Docker image:

```bash
docker compose run --rm pipeline python -m job_market_pipeline.main run
```

This executes the extraction, transformation and loading stages without requiring an Airflow DAG run.

The container is removed after execution. PostgreSQL data and the shared pipeline storage volume are preserved.

### 3. Execute individual stages

You can also execute the pipeline stages separately:

**Extract**

```bash
docker compose run --rm pipeline python -m job_market_pipeline.main extract
```

**Transform**

```bash
docker compose run --rm pipeline python -m job_market_pipeline.main transform --run-id <run_id>
```

**Load**

```bash
docker compose run --rm pipeline python -m job_market_pipeline.main load --run-id <run_id>
```

**Note: When running stages separately, retrieve the Run ID generated and reported in the extraction log. Use that same Run ID wherever <run_id> appears in the subsequent transformation and loading commands.**

</details>

