from datetime import date

import pandas as pd
from pandas.testing import assert_frame_equal


def test_parquet_roundtrip(tmp_path):
    """
    Verify that Parquet preserves the data types and values
    required by our Adzuna ETL pipeline.
    """

    # Create representative data from our transformed tables.
    original = pd.DataFrame(
        {
            "location_area": [
                ["UK", "England", "London"],
                None,
            ],
            "salary_min": [
                50000.0,
                float("nan"),
            ],
            "salary_is_predicted": pd.Series(
                [True, pd.NA],
                dtype="boolean",
            ),
            "full_date": [
                date(2026, 10, 17),
                date(2026, 10, 18),
            ],
            "ingested_at": pd.to_datetime(
                [
                    "2026-10-17T12:30:00Z",
                    "2026-10-18T09:15:00Z",
                ],
                utc=True,
            ),
        }
    )

    # Save the DataFrame to a temporary Parquet file.
    output_file = tmp_path / "test.parquet"

    original.to_parquet(
        output_file,
        engine="pyarrow",
        index=False,
    )

    # Read the saved file back into a DataFrame.
    restored = pd.read_parquet(
        output_file,
        engine="pyarrow",
    )

    # PyArrow may restore nested lists as NumPy arrays.
    # Convert them back to Python lists.
    restored["location_area"] = restored["location_area"].map(
        lambda value: value.tolist()
        if hasattr(value, "tolist")
        else value
    )

    # Verify that the restored DataFrame matches the original.
    assert_frame_equal(original, restored)
