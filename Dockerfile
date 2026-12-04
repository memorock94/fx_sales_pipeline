FROM apache/airflow:2.10.4

USER root
# Install Java 17 (required by PySpark inside the Airflow container)
RUN apt-get update && apt-get install -y openjdk-17-jre-headless && apt-get clean

USER airflow
# Install PySpark inside Airflow's Python environment
RUN pip install --no-cache-dir pyspark
