# Dockerfile-airflow
FROM apache/airflow:2.9.3

# Switch to airflow user first
USER airflow

# Install dbt and other required python packages
RUN pip install --no-cache-dir \
    dbt-core \
    dbt-snowflake \
    boto3 \
    snowflake-connector-python \
    python-dotenv