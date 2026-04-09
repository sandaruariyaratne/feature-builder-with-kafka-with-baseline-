import pandas as pd
import numpy as np


class FeatureValidator:

    def __init__(self, method='standard', correlation_threshold=0.95, mode="stream"):
        """
        mode:
        - "batch" → strict validation (blocks pipeline)
        - "stream" → soft validation (Kafka-friendly)
        """
        self.method = method
        self.correlation_threshold = correlation_threshold
        self.mode = mode

    def validate(self, df: pd.DataFrame):

        print("Starting Feature Validation...")

        # =========================
        # 0. Empty check
        # =========================
        if df is None or df.empty:
            msg = "Feature DataFrame is empty."

            if self.mode == "batch":
                print("CRITICAL:", msg)
                return False
            else:
                print("STREAM WARNING:", msg)
                return {"valid": False, "score": 0.0, "reason": msg}

        columns = df.columns.tolist()

        if len(columns) == 0:
            msg = "No features found."

            if self.mode == "batch":
                print("CRITICAL:", msg)
                return False
            else:
                return {"valid": False, "score": 0.0, "reason": msg}

        print(f"Validating {len(columns)} features: {columns}")

        issues = 0
        total_checks = 4

        # =========================
        # 1. Null check
        # =========================
        null_count = df.isnull().sum().sum()
        if null_count > 0:
            print(f"WARNING: Found {null_count} null values.")
            issues += 1

        # =========================
        # 2. Inf check
        # =========================
        numeric_df = df.select_dtypes(include=[np.number])

        if np.isinf(numeric_df.values).any():
            print("WARNING: Infinite values detected.")
            issues += 1

        # =========================
        # 3. Range check
        # =========================
        if self.method == 'standard':
            if (numeric_df.abs() > 10).any().any():
                print("WARNING: Extreme Z-score values detected (>10)")
                issues += 1

        elif self.method == 'minmax':
            if ((numeric_df < 0) | (numeric_df > 1)).any().any():
                print("WARNING: Values outside [0,1] range detected")
                issues += 1

        # =========================
        # 4. Correlation check
        # =========================
        if numeric_df.shape[1] > 1:
            corr_matrix = numeric_df.corr().abs()

            upper = corr_matrix.where(
                np.triu(np.ones(corr_matrix.shape), k=1).astype(bool)
            )

            to_drop = [
                col for col in upper.columns
                if any(upper[col] > self.correlation_threshold)
            ]

            if to_drop:
                print(f"INFO: Highly correlated features: {to_drop}")
                issues += 1

        # =========================
        # FINAL SCORE
        # =========================
        score = max(0.0, 1.0 - (issues / total_checks))

        print(f"Validation Score: {score:.2f}")

        # =========================
        # OUTPUT MODE HANDLING
        # =========================
        if self.mode == "batch":
            if score < 0.5:
                print("CRITICAL: Validation Failed")
                return False
            print("Validation Passed")
            return True

        else:
            return {
                "valid": score >= 0.5,
                "score": score,
                "issues": issues,
                "total_checks": total_checks
            }