import pandas as pd


class AggregationEngine:

    def __init__(self):
        pass

    def aggregate_window(self, window: pd.DataFrame) -> dict:
        """
        Processes ONE streaming window and returns ONE feature row
        (Kafka-style real-time computation)
        """

        if window is None or window.empty or len(window) < 2:
            return {}

        window = window.sort_index()
        feature = {}
        cols = window.columns

        # ==========================================
        # 1. ENGINEERED FEATURES (Streaming-safe)
        # ==========================================

        # A. Memory Growth Rate
        if 'memory_usage' in cols:
            mem = window['memory_usage']
            time_diff = (window.index[-1] - window.index[-2]).total_seconds()

            feature['memory_growth_rate'] = (
                abs((mem.iloc[-1] - mem.iloc[-2]) / time_diff)
                if time_diff > 0 else 0
            )

        # B. Restart Flag
        if 'container_start_time_seconds' in cols:
            feature['restart_flag'] = int(
                window['container_start_time_seconds'].nunique() > 1
            )

        # C. Memory Pressure
        if 'memory_usage' in cols and 'node_memory_MemAvailable_bytes' in cols:
            mem_usage = window['memory_usage'].iloc[-1]
            node_mem = window['node_memory_MemAvailable_bytes'].iloc[-1]
            feature['memory_pressure'] = mem_usage / (node_mem + 1e-9)

        # D. CPU Ratio
        if 'cpu_usage_rate' in cols and 'node_cpu_total' in cols:
            cpu_container = window['cpu_usage_rate']
            cpu_node = window['node_cpu_total']
            time_diff_full = (window.index[-1] - window.index[0]).total_seconds()

            if time_diff_full > 0:
                rate_container = (cpu_container.iloc[-1] - cpu_container.iloc[0]) / time_diff_full
                rate_node = (cpu_node.iloc[-1] - cpu_node.iloc[0]) / time_diff_full
                feature['cpu_ratio'] = rate_container / rate_node if rate_node > 0 else 0
            else:
                feature['cpu_ratio'] = 0

        # E. Failure Streak
        error_col = (
            'error_rate' if 'error_rate' in cols else
            'probe_success' if 'probe_success' in cols else None
        )

        if error_col:
            probe = window[error_col].tolist()
            streak = 0

            for val in reversed(probe):
                is_failed = val > 0.1 if error_col == 'error_rate' else val == 0
                if is_failed:
                    streak += 1
                else:
                    break

            feature['failure_streak'] = streak

        # ==========================================
        # 2. RAW METRICS (last observed values)
        # ==========================================
        for col in cols:
            feature[col] = window[col].iloc[-1]

        # Timestamp
        feature['timestamp'] = window.index.max()

        return feature