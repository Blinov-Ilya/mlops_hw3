import json
from pathlib import Path

import pandas as pd


DB = "state/labeled.db"
MODELS = Path("output/models")
LATEST = MODELS / "latest.json"


def shift(month, n):
    return str(pd.Period(month, freq="M") + n)


def status():
    return json.loads(LATEST.read_text())


def save_status(info):
    tmp = LATEST.with_suffix(".tmp")
    tmp.write_text(json.dumps(info, indent=2))
    tmp.replace(LATEST)
