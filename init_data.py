import sqlite3

import joblib
import pandas as pd
from sklearn.tree import DecisionTreeClassifier

from pipeline.features import features, make_model
from pipeline.storage import DB, LATEST, MODELS, save_status, shift


def init():
    columns = ["transaction_time", "cat_id", "amount", "population_city", "target"]
    df = pd.read_csv("/data/train.csv", usecols=columns)
    df["transaction_time"] = pd.to_datetime(df["transaction_time"]).dt.strftime("%Y-%m-%d %H:%M")
    with sqlite3.connect(DB) as conn:
        df.to_sql("labeled", conn, index=False, if_exists="replace")
        conn.execute("CREATE INDEX idx_time ON labeled(transaction_time)")
        conn.execute("CREATE TABLE IF NOT EXISTS batches (run_id TEXT PRIMARY KEY, month TEXT)")

    sample = df.sample(5000, random_state=42)
    sample.drop(columns=["target", "transaction_time"]).to_csv("output/transactions.csv", index=False)

    first = df["transaction_time"].min()[:7]
    train = df[df["transaction_time"] < shift(first, 2)]
    model = make_model(DecisionTreeClassifier(max_depth=3, class_weight="balanced", random_state=42))
    model.fit(features(train), train["target"])
    joblib.dump(model, MODELS / "initial.joblib")
    save_status({"month": shift(first, 2), "version": "initial"})


if not LATEST.exists():
    init()
