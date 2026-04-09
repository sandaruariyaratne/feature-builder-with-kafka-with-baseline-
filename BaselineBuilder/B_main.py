from B_pipeline import BaselinePipeline


def main():
    # 🔧 CONFIG
    API_URL = "http://127.0.0.1:8000/api/v1/metrics/retrieval"

    payload = {
        "application_id": 1,
        "blackbox_probe_name": "blackbox-app",
        "container_name": "backend",
        "lookback_window": "5m",
        "selection_mode": "manual",
        "manual_start": "2026-03-26T10:00:00",
        "manual_end": "2026-03-26T18:00:00"
    }

    # 🚀 Run pipeline
    B_pipeline = BaselinePipeline(
        api_url=API_URL,
        window_size="5min"
    )

    feature_df, baseline_stats = B_pipeline.run(payload)

    # Optional debug prints
    if feature_df is not None:
        print("\n📊 Final Feature DataFrame:")
        print(feature_df.head())

    if baseline_stats is not None:
        print("\n📦 Baseline Stats Keys:")
        print(list(baseline_stats.keys()))


if __name__ == "__main__":
    main()