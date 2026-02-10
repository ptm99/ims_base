ARG AIRFLOW_IMG=apache/airflow
ARG AIRFLOW_VERSION=2.10.4-python3.12
FROM ${AIRFLOW_IMG}:${AIRFLOW_VERSION}

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
