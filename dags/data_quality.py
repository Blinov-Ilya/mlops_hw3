from datetime import datetime

from airflow.decorators import dag, task

from pipeline.quality import check_data, write_report


@dag(schedule="2-59/5 * * * *", start_date=datetime(2024, 1, 1),
     catchup=False, max_active_runs=1)
def data_quality():
    checks = task(check_data)()
    task(write_report)(checks)


data_quality()
