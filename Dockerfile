FROM apache/airflow:2.10.5-python3.11

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
ENV PYTHONPATH=/opt/airflow
RUN mkdir -p state output/models output/reports
COPY pipeline pipeline
COPY dags dags
COPY *.py ./
