import argparse
import logging
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

from job_market_pipeline.client.adzuna_client import AdzunaClient
from job_market_pipeline.extract.job_extractor import JobExtractor
from job_market_pipeline.transform.job_transformer import JobTransformer
from job_market_pipeline.load.postgres_loader import PostgresLoader
from job_market_pipeline.storage.intermediate import IntermediateStorage
from job_market_pipeline.logging.logger import init_logging


logger = logging.getLogger(__name__)

DATA_DIR = Path("data/intermediate")

COUNTRIES = ["gb", "us", "ca"]

ROLES = [
    "data engineer",
    "data analyst",
    "analytics engineer",
]

RESULTS_PER_PAGE = 50
MAX_PAGES = 5


def generate_run_id() -> str:
    """Generate a unique identifier for a pipeline execution."""

    timestamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    return f"{timestamp}_{uuid4().hex[:8]}"


def extract_jobs(storage: IntermediateStorage) -> None:
    """Extract Adzuna jobs and save them as JSONL."""

    logger.info("Starting extraction")

    # Avoid repeating API requests when a completed snapshot exists.
    raw_file = storage.run_dir / "jobs.jsonl"

    if raw_file.is_file():
        logger.info("Existing extraction found: %s", raw_file)
        return

    with AdzunaClient() as client:
        extractor = JobExtractor(
            client=client,
            countries=COUNTRIES,
            roles=ROLES,
            results_per_page=RESULTS_PER_PAGE,
            max_pages=MAX_PAGES,
        )

        output_file = storage.write_raw_batches(
            extractor.extract()
        )

    logger.info("Extraction completed: %s", output_file)


def transform_jobs(storage: IntermediateStorage) -> None:
    """Transform extracted jobs and save five Parquet tables."""

    logger.info("Starting transformation")

    # Reuse completed output when retrying the same run.
    completed_dir = storage.run_dir / "tables"
    ready_file = completed_dir / "tables.ready"

    if ready_file.is_file():
        # Verify that all five Parquet files are present and readable.
        storage.read_tables()

        logger.info(
            "Transformation already completed for run: %s",
            storage.run_dir.name,
        )
        return

    # Read the completed JSONL snapshot.
    jobs = storage.read_raw_jobs()

    if not jobs:
        raise ValueError(
            "Extraction produced no jobs. Transformation cannot continue."
        )

    transformer = JobTransformer()

    tables = transformer.transform(jobs)

    output_files = storage.write_tables(tables)

    logger.info(
        "Transformation completed: %s Parquet files",
        len(output_files),
    )


def load_jobs(storage: IntermediateStorage) -> None:
    """Load transformed tables into PostgreSQL."""

    logger.info("Starting PostgreSQL load")

    # Read the five completed Parquet datasets.
    tables = storage.read_tables()

    loader = PostgresLoader()

    try:
        # The loader handles the database transaction.
        loader.load(tables)

    finally:
        # Release the database connection pool.
        loader.close()

    logger.info("PostgreSQL load completed")

    # Delete intermediate files only after a successful load.
    storage.cleanup()

    logger.info("Intermediate files cleaned up")


def run_pipeline(storage: IntermediateStorage) -> None:
    """Execute the complete pipeline in order."""

    logger.info("Starting pipeline: %s", storage.run_dir.name)

    extract_jobs(storage)
    transform_jobs(storage)
    load_jobs(storage)

    logger.info("Pipeline completed successfully")


def main() -> None:
    """Provide a command-line entry point for pipeline execution."""

    parser = argparse.ArgumentParser(
        description="Adzuna job-market data pipeline"
    )

    parser.add_argument(
        "command",
        choices=["extract", "transform", "load", "run"],
        help="Pipeline stage to execute",
    )

    parser.add_argument(
        "--run-id",
        help="Identifier shared by stages of the same pipeline execution",
    )

    args = parser.parse_args()

    init_logging(level=logging.INFO)

    # Standalone extraction and full runs can start new executions.
    if args.command in {"extract", "run"}:
        run_id = args.run_id or generate_run_id()

    else:
        # Transform and load must refer to an existing execution.
        if not args.run_id:
            parser.error(
                f"'--run-id' is required for '{args.command}'"
            )

        run_id = args.run_id

    storage = IntermediateStorage(
        base_dir=DATA_DIR,
        run_id=run_id,
    )

    logger.info("Run ID: %s", run_id)

    if args.command == "extract":
        extract_jobs(storage)

    elif args.command == "transform":
        transform_jobs(storage)

    elif args.command == "load":
        load_jobs(storage)

    else:
        run_pipeline(storage)


if __name__ == "__main__":
    main()
