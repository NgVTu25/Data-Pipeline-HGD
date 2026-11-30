FROM apache/airflow:2.10.4-python3.11

USER airflow

RUN pip install --no-cache-dir \
    "oracledb>=2.0.0" \
    "python-dotenv>=1.0.1" \
    "requests>=2.31.0" \
    "pydantic>=2.6.0" \
    "pydantic-settings>=2.2.0"

ENV PYTHONPATH=/opt/airflow
