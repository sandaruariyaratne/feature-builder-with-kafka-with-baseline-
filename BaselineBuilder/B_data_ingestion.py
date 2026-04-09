import pandas as pd
import requests
from typing import Dict, List, Optional

class DataIngestor:
    def __init__(self, api_url: str):
        self.api_url = api_url
        self.session = requests.Session()

    def ingest(self, payload: Dict) -> pd.DataFrame:
        try:
            print("Calling Data Retrieval API...")

            response = self.session.post(self.api_url, json=payload, timeout=30)
            response.raise_for_status()
            data = response.json()

            # The engine now looks at whatever the retrieval engine sends back
            metrics_data = data.get("metrics", {})
            if not metrics_data:
                raise ValueError("No metrics found in response")

            dfs = []

            # 🔄 Iterating over ALL keys present in the response
            for metric_name, series_list in metrics_data.items():
                
                if not series_list:
                    continue

                series_dfs = []

                for series in series_list:
                    values = series.get("values", [])
                    if not values:
                        continue

                    # Create DataFrame for this specific label/series
                    df = pd.DataFrame(values, columns=["timestamp", "value"])

                    # Process timestamps and values
                    df["timestamp"] = pd.to_datetime(df["timestamp"], unit="s")
                    df["value"] = pd.to_numeric(df["value"], errors="coerce")

                    df = df.set_index("timestamp")
                    series_dfs.append(df)

                if not series_dfs:
                    continue

                # 🔗 Combine multiple series (labels) for the SAME metric name
                combined_df = pd.concat(series_dfs, axis=1)

                # 📊 Aggregate across labels (e.g., average multiple container CPUs into one metric)
                # We use the key name directly as the column header
                combined_df[metric_name] = combined_df.mean(axis=1)

                dfs.append(combined_df[[metric_name]])

            if not dfs:
                raise ValueError("No valid metrics could be processed from the response")

            # 🔗 Merge all different metrics into one feature table
            final_df = pd.concat(dfs, axis=1).sort_index()

            print(f"Ingestion complete ✅ Shape: {final_df.shape}")
            print(f"Metrics Processed: {list(final_df.columns)}")
            
            return final_df

        except Exception as e:
            print(f"Error during ingestion: {e}")
            return pd.DataFrame()