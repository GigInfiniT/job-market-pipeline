FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt .

RUN pip install --no-cache-dir --progress-bar=on --timeout=300 --retries=5 -r requirements.txt

COPY . .

RUN pip install --no-cache-dir --no-deps .

CMD ["python", "-m", "job_market_pipeline.main", "--help"]