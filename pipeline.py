import pandas as pd

from data_ingestion import DataIngestor
from data_preprocessing import DataPreprocessor
from windowing import WindowingEngine
from aggregation import AggregationEngine
from transformation import TransformationLayer
from validation import FeatureValidator


class FeaturePipeline:

    def __init__(
        self,
        kafka_topic: str,
        bootstrap_servers: str = "localhost:9092"
    ):

        # ========================
        # Core Streaming Components
        # ========================
        self.ingestor = DataIngestor(
            topic=kafka_topic,
            bootstrap_servers=bootstrap_servers
        )

        self.windowing = WindowingEngine(window_size="5min")
        self.preprocessor = DataPreprocessor()
        self.aggregator = AggregationEngine()
        self.transformer = TransformationLayer()
        self.validator = FeatureValidator(mode="stream")

    def run(self):

        print("🚀 Starting Feature Pipeline (Kafka Streaming Mode)...")

        # Kafka stream loop
        for raw_df in self.ingestor.stream():

            if raw_df.empty:
                continue

            # ========================
            # 1. Windowing
            # ========================
            self.windowing.add(raw_df)
            window_df = self.windowing.get_window()

            if window_df.empty or len(window_df) < 2:
                continue

            # ========================
            # 2. Preprocessing
            # ========================
            clean_df = self.preprocessor.clean(window_df)

            if clean_df.empty:
                continue

            # ========================
            # 3. Feature Aggregation
            # ========================
            feature_dict = self.aggregator.aggregate_window(clean_df)

            if not feature_dict:
                continue

            # convert dict → DataFrame for transform/validation
            feature_df = pd.DataFrame([feature_dict])
            feature_df.set_index("timestamp", inplace=True)

            # ========================
            # 4. Transformation
            # ========================
            transformed = self.transformer.transform_batch(feature_df)

            # ========================
            # 5. Validation
            # ========================
            validation_result = self.validator.validate(transformed)

            # ========================
            # 6. OUTPUT
            # ========================
            print("\n📊 FINAL FEATURES:")
            print(transformed.tail(1))

            print("\n🧪 VALIDATION RESULT:")
            print(validation_result)

            print("\n" + "-" * 80)