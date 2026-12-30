"""Tests for PySpark nested JSON explode parsing and error spike anomaly detection."""

from __future__ import annotations

import pytest
from src.generate_logs import generate_nested_logs
from src.analyze_logs_pyspark import analyze_logs, create_spark


@pytest.fixture(scope="module")
def spark_results(tmp_path_factory):
    log_path = tmp_path_factory.mktemp("logs") / "app_logs.jsonl"
    stats = generate_nested_logs(output_path=log_path, n_sessions=3000, seed=42)
    spark = create_spark("test-json-logs")
    try:
        res = analyze_logs(spark, log_path=log_path)
        yield (
            stats,
            res["exploded"].count(),
            res["daily_stats"].toPandas(),
            res["event_type_stats"].toPandas(),
            res["root_cause"].toPandas(),
        )
    finally:
        spark.stop()


def test_explode_count_matches_generated_events(spark_results):
    stats, exploded_cnt, _, ev_pd, _ = spark_results
    assert exploded_cnt == stats["events"]
    assert int(ev_pd["events_cnt"].sum()) == stats["events"]


def test_anomaly_detected_on_nov_18(spark_results):
    _, _, daily_pd, _, rc_pd = spark_results
    anomaly_dates = {str(d) for d in daily_pd.loc[daily_pd["is_anomaly"], "event_date"]}
    assert "2025-11-18" in anomaly_dates

    top_rc = rc_pd.iloc[0]
    assert top_rc["platform"] == "android"
    assert top_rc["app_version"] == "2.4.0"
    assert top_rc["error_code"] == "PAYMENT_TIMEOUT_504"
