# Official Airflow image plus what the pipeline needs that it does not ship.
FROM apache/airflow:3.4.1

# apache-airflow is listed so pip fails instead of silently changing its version.
RUN pip install --no-cache-dir "apache-airflow==3.4.1" "ta==0.11.0"
