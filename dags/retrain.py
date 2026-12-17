from datetime import datetime, timedelta

from airflow.decorators import dag, task

from pipeline.retrain import prepare_window, train, compare, publish


@dag(schedule="*/5 * * * *", start_date=datetime(2024, 1, 1),
     catchup=False, max_active_runs=1,
     default_args={"retries": 1, "retry_delay": timedelta(seconds=15)})
def retrain():
    month = task(prepare_window)()
    candidate = task(train)(month)
    metrics = task(compare)(candidate)
    task(publish)(metrics)


retrain()
