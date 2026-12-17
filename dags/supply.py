from datetime import datetime

from airflow.decorators import dag, task

from pipeline.supply import add_month


@dag(schedule="*/5 * * * *", start_date=datetime(2024, 1, 1),
     catchup=False, max_active_runs=1)
def supply():
    task(add_month)()


supply()
