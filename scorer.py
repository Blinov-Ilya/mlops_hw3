import json
from pathlib import Path

import joblib
import pandas as pd
from kafka import KafkaConsumer, KafkaProducer

from pipeline.features import features


models = Path("output/models")
consumer = KafkaConsumer(
    "transactions",
    bootstrap_servers="kafka:9092",
    group_id="scorer",
    auto_offset_reset="earliest",
    value_deserializer=json.loads,
)
producer = KafkaProducer(
    bootstrap_servers="kafka:9092",
    value_serializer=lambda row: json.dumps(row).encode(),
)

version = None
for message in consumer:
    current = json.loads((models / "latest.json").read_text())["version"]
    if current != version:
        model = joblib.load(models / f"{current}.joblib")
        version = current

    row = message.value
    x = features(pd.DataFrame([row["data"]]))
    score = float(model.predict_proba(x)[0, 1])
    result = {
        "transaction_id": row["transaction_id"],
        "score": score,
        "fraud_flag": int(score > 0.5),
        "model_version": version,
    }
    producer.send("scoring", [result]).get(timeout=30)
    print(json.dumps(result))
