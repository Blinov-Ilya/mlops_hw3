import shutil
import sqlite3

import joblib
import pandas as pd
from airflow.exceptions import AirflowSkipException
from sklearn.ensemble import RandomForestClassifier
from sklearn.metrics import average_precision_score

from pipeline.features import features, make_model
from pipeline.storage import DB, MODELS, save_status, shift, status


def prepare_window(run_id=None):
    """Читает три месяца витрины, перезаписывает train и test, указатель не меняет."""
    current = status()
    if run_id and current.get("run_id") == run_id:
        raise AirflowSkipException("Запуск уже обработан")
    month = shift(current["month"], 1)
    start = shift(month, -2)
    with sqlite3.connect(DB) as conn:
        df = pd.read_sql_query(
            "SELECT * FROM labeled WHERE transaction_time >= ? AND transaction_time < ?",
            conn, params=(start, shift(month, 1)),
        )
    months = df["transaction_time"].str[:7]
    if month not in months.values:
        raise AirflowSkipException(f"В витрине пока нет {month}")
    if months.nunique() != 3:
        raise ValueError("Неполное окно обучения")

    train = df[months < month]
    test = df[months == month]
    train.to_pickle("state/train.pkl")
    test.to_pickle("state/test.pkl")
    print(f"Train {start} .. {shift(month, -1)}: {len(train)}, test {month}: {len(test)}")
    return month


def train(month):
    """Читает train, заново сохраняет кандидата с тем же seed вне каталога скоринга."""
    df = pd.read_pickle("state/train.pkl")
    model = make_model(RandomForestClassifier(
        n_estimators=30, max_depth=12, min_samples_leaf=5,
        class_weight="balanced", random_state=42,
    ))
    model.fit(features(df), df["target"])
    joblib.dump(model, "state/candidate.joblib")
    return month


def compare(month):
    """Читает обе модели и test, возвращает метрики в XCom, файлы не изменяет."""
    df = pd.read_pickle("state/test.pkl")
    x, y = features(df), df["target"]
    if y.nunique() != 2:
        raise ValueError("Для сравнения нужны оба класса")

    version = status()["version"]
    current = joblib.load(MODELS / f"{version}.joblib")
    candidate = joblib.load("state/candidate.joblib")
    return {
        "month": month,
        "previous": version,
        "previous_ap": float(average_precision_score(y, current.predict_proba(x)[:, 1])),
        "candidate_ap": float(average_precision_score(y, candidate.predict_proba(x)[:, 1])),
    }


def publish(metrics, run_id=None):
    """Читает метрики и кандидата, обновляет latest.json один раз после записи модели."""
    month = metrics["month"]
    if month <= status()["month"]:
        return
    version = metrics["previous"]
    if metrics["candidate_ap"] >= metrics["previous_ap"]:
        version = month
        tmp = MODELS / f"{month}.tmp"
        shutil.copyfile("state/candidate.joblib", tmp)
        tmp.replace(MODELS / f"{month}.joblib")

    info = dict(metrics, version=version, run_id=run_id)
    save_status(info)
    print(info)
