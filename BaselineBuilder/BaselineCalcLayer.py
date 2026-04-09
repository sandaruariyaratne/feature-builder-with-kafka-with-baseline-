import pandas as pd
import json

class BaselineCalculationLayer:
    def __init__(self, output_file="baseline_stats.json"):
        self.output_file = output_file

    def calculate_stats(self, feature_df: pd.DataFrame) -> dict:
        """
        Calculates Global Median and IQR for all columns in the feature_df.
        """
        if feature_df.empty:
            print("🚫 Feature DataFrame is empty. Baseline calculation aborted.")
            return {}

        print(f"🧮 Calculating global statistics for {len(feature_df.columns)} features...")
        
        baseline_stats = {}

        for column in feature_df.columns:
            # 1. Find the Median (The center point)
            median = feature_df[column].median()

            # 2. Find the Interquartile Range (The normal spread)
            q1 = feature_df[column].quantile(0.25)
            q3 = feature_df[column].quantile(0.75)
            iqr = q3 - q1

            # 3. Robustness Check: Prevent division by zero
            # If a metric is perfectly flat (like a constant 1 for probe_success),
            # the IQR will be 0. We default it to 1.0 to avoid math errors in scaling.
            if iqr == 0:
                iqr = 1.0

            baseline_stats[column] = {
                "median": float(median),
                "iqr": float(iqr)
            }

        # Save to JSON for the Transformation Layer to use later
        self._save_to_json(baseline_stats)
        
        return baseline_stats

    def _save_to_json(self, stats: dict):
        try:
            with open(self.output_file, 'w') as f:
                json.dump(stats, f, indent=4)
            print(f"💾 Baseline statistics successfully saved to {self.output_file}")
        except Exception as e:
            print(f"❌ Error saving JSON file: {e}")

    def print_summary(self, stats: dict):
        """Prints a clean summary of the calculated baseline."""
        print("\n" + "="*50)
        print(f"{'Metric/Feature':<35} | {'Median':<8} | {'IQR':<8}")
        print("-" * 50)
        for metric, vals in stats.items():
            print(f"{metric:<35} | {vals['median']:<8.4f} | {vals['iqr']:<8.4f}")
        print("="*50 + "\n")