import json
import re
import shutil
from pathlib import Path

import numpy as np
import pandas as pd


TABLE_NAMES = (
    "dim_company",
    "dim_location",
    "dim_date",
    "fact_jobs",
    "job_search_matches"
)


class IntermediateStorage:
    def __init__(self, base_dir: Path, run_id: str):
        if not isinstance(run_id, str) or not re.fullmatch(
            r"[A-Za-z0-9_-]+", run_id
        ):
            raise ValueError("run_id contains invalid characters.")

        self.run_dir = Path(base_dir) / run_id

    def write_raw_batches(self, batches):
        self.run_dir.mkdir(parents=True, exist_ok=True)

        temporary = self.run_dir / "jobs.jsonl.tmp"
        completed = self.run_dir / "jobs.jsonl"

        if completed.is_file():
            return completed

        try:
            with temporary.open("w", encoding="utf-8") as file:
                for batch in batches:
                    for job in batch:
                        file.write(
                            json.dumps(job, ensure_ascii=False) + "\n"
                        )

            temporary.replace(completed)

        except Exception:
            temporary.unlink(missing_ok=True)
            raise

        return completed

    def read_raw_jobs(self):
        path = self.run_dir / "jobs.jsonl"

        with path.open("r", encoding="utf-8") as file:
            return [
                json.loads(line)
                for line in file
                if line.strip()
            ]

    def write_tables(self, tables: dict[str, pd.DataFrame]):
        if set(tables) != set(TABLE_NAMES):
            raise ValueError("Expected exactly five project tables.")

        self.run_dir.mkdir(parents=True, exist_ok=True)

        staging = self.run_dir / "tables_staging"
        completed = self.run_dir / "tables"

        output_files = [
            completed / f"{name}.parquet"
            for name in TABLE_NAMES
        ]

        if (completed / "tables.ready").is_file():
            if all(path.is_file() for path in output_files):
                return output_files

            raise RuntimeError(
                "Completed tables are missing one or more files."
            )

        if completed.exists():
            raise RuntimeError(
                "Output directory already exists but is incomplete."
            )

        if staging.exists():
            shutil.rmtree(staging)

        staging.mkdir()

        try:
            for name in TABLE_NAMES:
                table = tables[name].copy()

                for column in table.select_dtypes(
                    include=["object"]
                ).columns:
                    if column != "location_area":
                        table[column] = table[column].where(
                            table[column].notna(),
                            None,
                        )

                table.to_parquet(
                    staging / f"{name}.parquet",
                    engine="pyarrow",
                    index=False
                )

            (staging / "tables.ready").touch()
            staging.rename(completed)

        except Exception:
            if staging.exists():
                shutil.rmtree(staging)
            raise

        return output_files

    def read_tables(self):
        directory = self.run_dir / "tables"

        if not (directory / "tables.ready").is_file():
            raise RuntimeError("Transformed tables are not ready.")

        if not all(
            (directory / f"{name}.parquet").is_file()
            for name in TABLE_NAMES
        ):
            raise RuntimeError(
                "One or more transformed tables are missing."
            )

        tables = {}

        for name in TABLE_NAMES:
            table = pd.read_parquet(
                directory / f"{name}.parquet",
                engine="pyarrow"
            )

            if "location_area" in table.columns:
                table["location_area"] = table[
                    "location_area"
                ].map(
                    lambda value: value.tolist()
                    if isinstance(value, np.ndarray)
                    else value
                )

            tables[name] = table

        return tables

    def cleanup(self):
        if self.run_dir.exists():
            shutil.rmtree(self.run_dir)
