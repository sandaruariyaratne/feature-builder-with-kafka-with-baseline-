import pandas as pd
import json
import numpy as np


class TransformationLayer:

    def __init__(self, baseline_path="baseline_stats.json"):
        self.baseline_path = baseline_path
        self.baselines = self._load_baselines()

    def _load_baselines(self):
        try:
            with open(self.baseline_path, 'r') as f:
                return json.load(f)
        except FileNotFoundError:
            print(f"⚠️ Baseline file not found: {self.baseline_path}")
            return {}
        except Exception as e:
            print(f"❌ Error loading baseline: {e}")
            return {}

    def transform_row(self, feature_row: dict) -> dict:
        """
        Streaming-friendly transformation:
        processes ONE feature event at a time
        """

        if not feature_row:
            return {}

        self.baselines = self._load_baselines()

        transformed = {}

        for col, value in feature_row.items():

            # skip timestamp
            if col == "timestamp":
                transformed[col] = value
                continue

            if col in self.baselines:
                median = self.baselines[col].get("median", 0)
                iqr = self.baselines[col].get("iqr", 1e-9)

                # avoid division errors
                if iqr == 0:
                    iqr = 1e-9

                # robust scaling
                scaled = (value - median) / iqr

                # anomaly weighting
                weighted = np.sign(scaled) * (scaled ** 2)

                transformed[col] = weighted
            else:
                # fallback: keep raw value
                transformed[col] = value

        return transformed

    def transform_batch(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        Backward compatibility (batch mode still supported)
        """

        if df.empty:
            return df

        self.baselines = self._load_baselines()

        scaled_df = df.copy()

        print(f"Transforming {len(df.columns)} features...")

        for col in df.columns:
            if col in self.baselines:
                median = self.baselines[col].get("median", 0)
                iqr = self.baselines[col].get("iqr", 1e-9)

                if iqr == 0:
                    iqr = 1e-9

                scaled_values = (df[col] - median) / iqr
                #weighted_values = np.sign(scaled_values) * (scaled_values ** 2)

                scaled_df[col] = scaled_values
            else:
                print(f"⏩ Metric '{col}' not in baseline. Skipping scaling.")

        return scaled_df