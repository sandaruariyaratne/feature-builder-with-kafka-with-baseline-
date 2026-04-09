from pipeline import FeaturePipeline


def main():

    # ========================
    # CONFIG
    # ========================
    KAFKA_TOPIC = "metrics-topic"
    KAFKA_SERVER = "localhost:9092"

    # ========================
    # START PIPELINE
    # ========================
    pipeline = FeaturePipeline(
        kafka_topic=KAFKA_TOPIC,
        bootstrap_servers=KAFKA_SERVER
    )

    pipeline.run()


if __name__ == "__main__":
    main()