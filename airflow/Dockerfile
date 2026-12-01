FROM apache/airflow:3.0.0

# 1. Copy and install dependencies first (cached unless requirements.txt changes)
COPY --chown=airflow:root requirements.txt /tmp/requirements.txt

RUN python -m venv /home/airflow/adzuna-venv \
    && /home/airflow/adzuna-venv/bin/python -m pip install \
        --no-cache-dir \
        --timeout 120 \
        --retries 10 \
        -r /tmp/requirements.txt

# 2. Copy and install application code (fast rebuild when src/ changes)
COPY --chown=airflow:root pyproject.toml /tmp/pyproject.toml
COPY --chown=airflow:root src /tmp/src

RUN /home/airflow/adzuna-venv/bin/python -m pip install \
        --no-cache-dir --no-deps /tmp \
    && /home/airflow/adzuna-venv/bin/python -m pip check
