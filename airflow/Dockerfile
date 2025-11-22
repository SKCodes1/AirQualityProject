FROM apache/airflow:2.9.1

USER root
# Install extra libraries
COPY requirements.txt /tmp/requirements.txt
RUN chown airflow:root /tmp/requirements.txt

USER airflow
RUN pip install --no-cache-dir -r /tmp/requirements.txt
