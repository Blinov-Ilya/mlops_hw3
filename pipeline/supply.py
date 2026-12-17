import sqlite3

import pandas as pd
from airflow.exceptions import AirflowSkipException

from pipeline.storage import DB, shift, status


BATCH = 10000
HISTORY = 24


def add_month(run_id=None):
    """Берёт строки витрины, вставляет новый месяц и удаляет старые в одной транзакции.
    Запись run_id в той же транзакции защищает от повторной вставки.
    """
    with sqlite3.connect(DB) as conn:
        if conn.execute("SELECT 1 FROM batches WHERE run_id = ?", (run_id,)).fetchone():
            return
        last = conn.execute("SELECT max(transaction_time) FROM labeled").fetchone()[0]
        month = shift(last[:7], 1)
        cutoff = shift(month, 1 - HISTORY)
        if cutoff > shift(status()["month"], -1):
            raise AirflowSkipException("Следующее окно ещё нужно для обучения")

        df = pd.read_sql_query("SELECT * FROM labeled ORDER BY random() LIMIT ?", conn, params=(BATCH,))
        time = pd.to_datetime(df["transaction_time"])
        days = time.dt.day.clip(upper=pd.Period(month).days_in_month)
        df["transaction_time"] = month + "-" + days.astype(str).str.zfill(2) + time.dt.strftime(" %H:%M")
        conn.executemany(
            "INSERT INTO labeled VALUES (?, ?, ?, ?, ?)",
            df.itertuples(index=False, name=None),
        )
        conn.execute("DELETE FROM labeled WHERE transaction_time < ?", (cutoff,))
        conn.execute("INSERT INTO batches VALUES (?, ?)", (run_id, month))
        print(f"Добавлен {month}, строк: {len(df)}, начало истории: {cutoff}")
