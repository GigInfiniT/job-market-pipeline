
FROM apache/airflow:3.0.0

# Copy the Adzuna application's dependency definitions and source.
COPY --chown=airflow:root requirements.txt /tmp/requirements.txt
COPY --chown=airflow:root pyproject.toml /tmp/pyproject.toml
COPY --chown=airflow:root src /tmp/src

# Create an isolated Python environment for Adzuna.
RUN python -m venv /home/airflow/adzuna-venv \
    && /home/airflow/adzuna-venv/bin/python -m pip install --no-cache-dir \
        -r /tmp/requirements.txt \
    && /home/airflow/adzuna-venv/bin/python -m pip install \
        --no-cache-dir --no-deps /tmp \
    && /home/airflow/adzuna-venv/bin/python -m pip check
