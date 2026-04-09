import pandas as pd
from kafka import KafkaConsumer
import json
from typing import Dict, List
from collections import defaultdict, deque


class DataIngestor:
    def __init__(
        self,
        topic: str,
        bootstrap_servers: str = "localhost:9092",
        group_id: str = "feature-builder-group",
        window_size: int = 30
    ):
        """
        window_size: number of seconds or events to keep in memory (basic windowing)
        """

        self.topic = topic
        self.window_size = window_size

        self.consumer = KafkaConsumer(
            topic,
            bootstrap_servers=bootstrap_servers,
            group_id=group_id,
            auto_offset_reset="latest",
            enable_auto_commit=True,
            value_deserializer=lambda x: json.loads(x.decode("utf-8"))
        )

        # buffer: {metric_name -> deque[(timestamp, value)]}
        self.buffer = defaultdict(deque)

    def _update_buffer(self, message: Dict):
        """
        Expected Kafka message format (important):
        {
            "metric_name": "cpu_usage",
            "timestamp": 1710000000,
            "value": 0.75
        }
        """

        metric = message.get("metric_name")
        timestamp = message.get("timestamp")
        value = message.get("value")

        if metric is None:
            return

        self.buffer[metric].append((timestamp, value))

        # simple sliding window (time-based optional improvement later)
        if len(self.buffer[metric]) > self.window_size:
            self.buffer[metric].popleft()

    def _build_dataframe(self) -> pd.DataFrame:
        dfs = []

        for metric_name, series in self.buffer.items():
            if not series:
                continue

            df = pd.DataFrame(series, columns=["timestamp", metric_name])

            df["timestamp"] = pd.to_datetime(df["timestamp"], unit="s")
            df = df.set_index("timestamp")

            dfs.append(df)

        if not dfs:
            return pd.DataFrame()

        final_df = pd.concat(dfs, axis=1).sort_index()
        return final_df

    def stream(self):
        """
        Generator that yields updated feature DataFrame continuously
        """

        print("🚀 Listening to Kafka stream...")

        for message in self.consumer:
            data = message.value

            # update internal buffer
            self._update_buffer(data)

            # build feature table
            df = self._build_dataframe()

            if not df.empty:
                yield df