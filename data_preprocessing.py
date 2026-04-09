import pandas as pd
import numpy as np


class DataPreprocessor:
    def __init__(self, resample_rule: str = "1s"):
        self.resample_rule = resample_rule

    def clean(self, df: pd.DataFrame) -> pd.DataFrame:

        if df.empty:
            return df  # in streaming, empty is normal sometimes

        if not isinstance(df.index, pd.DatetimeIndex):
            raise ValueError("DataFrame index must be DatetimeIndex")

        # 1️⃣ Ensure numeric
        df = df.apply(pd.to_numeric, errors="coerce")

        # 2️⃣ Sort by time
        df = df.sort_index()

        # 3️⃣ Remove duplicate timestamps (Kafka can produce duplicates)
        df = df[~df.index.duplicated(keep="last")]

        # 4️⃣ Resample (ONLY works well if enough points exist)
        if len(df) > 1:
            df = df.resample(self.resample_rule).mean()

        # 5️⃣ Handle missing values (stream-safe strategy)
        df = df.ffill(limit=5)
        df = df.interpolate(method="linear", limit_area="inside")
        df = df.fillna(0)

        # 6️⃣ Optional: remove constant columns (safe version)
        if not df.empty and len(df) > 1:
            df = df.loc[:, (df != df.iloc[0]).any()]

        print(f"Preprocessing complete. Shape: {df.shape}")

        return df