import numpy as np
import pandas as pd
from sklearn.compose import make_column_transformer
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import OneHotEncoder


def make_model(classifier):
    encoder = make_column_transformer(
        (OneHotEncoder(handle_unknown="ignore"), ["category"]),
        remainder="passthrough",
    )
    return make_pipeline(encoder, classifier)


def features(df):
    time = pd.to_datetime(df["transaction_time"])
    angle = 2 * np.pi * (time.dt.hour + time.dt.minute / 60) / 24
    return pd.DataFrame({
        "log_amount": np.log1p(df["amount"]),
        "log_population": np.log1p(df["population_city"]),
        "hour_sin": np.sin(angle),
        "hour_cos": np.cos(angle),
        "online": df["cat_id"].str.endswith("_net").astype(int),
        "category": df["cat_id"],
    })
