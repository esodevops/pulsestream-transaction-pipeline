FROM apache/airflow:3.3.2-python3.12

COPY requirements.txt /tmp/pulsestream-requirements.txt
RUN pip install --no-cache-dir -r /tmp/pulsestream-requirements.txt
RUN mkdir -p /opt/airflow/data && chmod g+w /opt/airflow/data
