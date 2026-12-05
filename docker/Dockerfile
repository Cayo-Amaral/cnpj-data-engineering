
FROM apache/airflow:3.4.0

# Install Java 21
USER root

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        openjdk-21-jre-headless \
        gzip \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# Set JAVA_HOME environment variable
ENV JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64

# Back to airflow user to prevent permission issues
USER airflow

# Install PySpark and JupyterLab
RUN pip install --no-cache-dir \
    "pyspark==4.1.0" \
    "jupyterlab" \
    "ipykernel" \
    "mysql-connector-python"
