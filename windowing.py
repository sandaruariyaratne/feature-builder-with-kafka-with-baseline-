import pandas as pd
from collections import deque
from typing import List


class WindowingEngine:

    def __init__(self, window_size="5min"):
        self.window_size = pd.Timedelta(window_size)

        # buffer for streaming data
        self.buffer = deque()

    def add(self, df: pd.DataFrame):
        """
        Add new streaming batch into buffer
        """

        if df.empty:
            return

        if not isinstance(df.index, pd.DatetimeIndex):
            raise ValueError("Index must be DatetimeIndex")

        for ts, row in df.iterrows():
            self.buffer.append((ts, row))

        self._trim()

    def _trim(self):
        """
        Keep only data inside window_size
        """
        if not self.buffer:
            return

        latest_time = self.buffer[-1][0]

        while self.buffer and (latest_time - self.buffer[0][0]) > self.window_size:
            self.buffer.popleft()

    def get_window(self) -> pd.DataFrame:
        """
        Returns current active window as DataFrame
        """

        if not self.buffer:
            return pd.DataFrame()

        data = list(self.buffer)

        df = pd.DataFrame(
            [row for _, row in data],
            index=[ts for ts, _ in data]
        )

        return df.sort_index()

    def get_all_windows(self):
        """
        For compatibility: returns current rolling window only
        (Kafka systems do not usually return historical windows in batch)
        """

        window_df = self.get_window()
        return [window_df] if not window_df.empty else []