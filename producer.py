import json
import random
import time
from datetime import datetime
from uuid import uuid4

import pandas as pd
from kafka import KafkaProducer


rows = pd.read_csv("output/transactions.csv").to_dict("records")
producer = KafkaProducer(
    bootstrap_servers="kafka:9092",
    value_serializer=lambda row: json.dumps(row).encode(),
)

while True:
    data = random.choice(rows).copy()
    data["transaction_time"] = datetime.now().strftime("%Y-%m-%d %H:%M")
    message = {"transaction_id": str(uuid4()), "data": data}
    producer.send("transactions", message).get(timeout=30)
    time.sleep(1)
