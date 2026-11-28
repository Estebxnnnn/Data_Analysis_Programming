# Lightweight image for the two dashboards (Workshop 4). It does not include Airflow or
# Spark: the apps only read the Gold Parquet files with pandas.
FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt pytest
ENV PYTHONUNBUFFERED=1 DASH_HOST=0.0.0.0
