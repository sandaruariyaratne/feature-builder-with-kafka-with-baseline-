from B_data_ingestion import DataIngestor
from B_data_preprocessing import DataPreprocessor
from B_windowing import WindowingEngine
from B_aggregation import AggregationEngine
from BaselineCalcLayer import BaselineCalculationLayer


class BaselinePipeline:

    def __init__(self, api_url: str, window_size: str = "5min"):
        self.ingestor = DataIngestor(api_url)
        self.preprocessor = DataPreprocessor()
        self.windower = WindowingEngine(window_size)
        self.aggregator = AggregationEngine()
        self.baseline_calc = BaselineCalculationLayer()

    def run(self, payload: dict):
        print("\n🚀 Starting Feature Pipeline...\n")

        # 1️⃣ Ingestion
        raw_df = self.ingestor.ingest(payload)
        if raw_df.empty:
            print("❌ Ingestion failed or returned empty data.")
            return None, None

        # 2️⃣ Preprocessing
        clean_df = self.preprocessor.clean(raw_df)
        if clean_df.empty:
            print("❌ Preprocessing failed.")
            return None, None

        # 3️⃣ Windowing
        windows = self.windower.create_windows(clean_df)
        if not windows:
            print("❌ No windows generated.")
            return None, None

        # 4️⃣ Aggregation / Feature Engineering
        feature_df = self.aggregator.aggregate(windows)
        if feature_df.empty:
            print("❌ Feature aggregation failed.")
            return None, None

        # 5️⃣ Baseline Calculation
        baseline_stats = self.baseline_calc.calculate_stats(feature_df)
        self.baseline_calc.print_summary(baseline_stats)

        print("\n✅ Pipeline completed successfully!")

        return feature_df, baseline_stats