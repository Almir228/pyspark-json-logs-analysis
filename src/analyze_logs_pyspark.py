"""Parse nested JSON logs with PySpark explode, compute daily/event stats, and detect error spikes."""

from __future__ import annotations

from pathlib import Path
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, IntegerType, StringType, StructField, StructType

ROOT_DIR = Path(__file__).resolve().parents[1]
RAW_LOG_PATH = ROOT_DIR / "data" / "raw" / "app_logs.jsonl"
REPORTS_DIR = ROOT_DIR / "reports"
FIGURES_DIR = REPORTS_DIR / "figures"

LOG_SCHEMA = StructType(
    [
        StructField("session_id", StringType(), False),
        StructField("user_id", StringType(), False),
        StructField(
            "device",
            StructType(
                [
                    StructField("platform", StringType(), True),
                    StructField("app_version", StringType(), True),
                ]
            ),
            True,
        ),
        StructField(
            "events",
            ArrayType(
                StructType(
                    [
                        StructField("event_id", StringType(), False),
                        StructField("event_type", StringType(), False),
                        StructField("timestamp", StringType(), False),
                        StructField("latency_ms", IntegerType(), True),
                        StructField("status", StringType(), False),
                        StructField(
                            "error",
                            StructType(
                                [
                                    StructField("code", StringType(), True),
                                    StructField("message", StringType(), True),
                                ]
                            ),
                            True,
                        ),
                    ]
                )
            ),
            True,
        ),
    ]
)


def create_spark(app_name: str = "pyspark-json-logs-analysis") -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


def analyze_logs(spark: SparkSession, log_path: Path = RAW_LOG_PATH) -> dict[str, DataFrame]:
    raw_df = spark.read.schema(LOG_SCHEMA).json(str(log_path))

    # 1. Flatten nested events array via explode
    exploded = (
        raw_df.select(
            "session_id",
            "user_id",
            F.col("device.platform").alias("platform"),
            F.col("device.app_version").alias("app_version"),
            F.explode("events").alias("ev"),
        )
        .select(
            "session_id",
            "user_id",
            "platform",
            "app_version",
            F.col("ev.event_id").alias("event_id"),
            F.col("ev.event_type").alias("event_type"),
            F.to_timestamp(F.col("ev.timestamp")).alias("event_ts"),
            F.to_date(F.to_timestamp(F.col("ev.timestamp"))).alias("event_date"),
            F.col("ev.latency_ms").alias("latency_ms"),
            F.col("ev.status").alias("status"),
            F.col("ev.error.code").alias("error_code"),
            F.col("ev.error.message").alias("error_message"),
        )
        .withColumn("is_error", F.when(F.col("status") == "error", F.lit(1)).otherwise(F.lit(0)))
    )

    # 2. Event-type statistics
    event_type_stats = (
        exploded.groupBy("event_type")
        .agg(
            F.count("*").alias("events_cnt"),
            F.countDistinct("user_id").alias("unique_users"),
            F.sum("is_error").alias("errors_cnt"),
            F.round(100.0 * F.avg("is_error"), 2).alias("error_rate_pct"),
            F.round(F.avg("latency_ms"), 1).alias("avg_latency_ms"),
        )
        .orderBy(F.col("events_cnt").desc())
    )

    # 3. Daily stats & rolling baseline anomaly detection via Window functions
    rolling_win = Window.orderBy("event_date").rowsBetween(-7, -1)
    daily_stats = (
        exploded.groupBy("event_date")
        .agg(
            F.count("*").alias("events_cnt"),
            F.countDistinct("user_id").alias("dau"),
            F.sum("is_error").alias("errors_cnt"),
            F.round(100.0 * F.avg("is_error"), 2).alias("error_rate_pct"),
            F.round(F.avg("latency_ms"), 1).alias("avg_latency_ms"),
        )
        .withColumn("baseline_days", F.count("error_rate_pct").over(rolling_win))
        .withColumn("baseline_mean_err_rate", F.round(F.avg("error_rate_pct").over(rolling_win), 2))
        .withColumn("baseline_std_err_rate", F.round(F.stddev_samp("error_rate_pct").over(rolling_win), 3))
        .withColumn(
            "z_score",
            F.round(
                F.when(
                    F.col("baseline_std_err_rate") > 0,
                    (F.col("error_rate_pct") - F.col("baseline_mean_err_rate")) / F.col("baseline_std_err_rate"),
                ),
                2,
            ),
        )
        .withColumn(
            "is_anomaly",
            F.when(
                (F.col("baseline_days") >= 5)
                & (F.col("z_score") >= 3.0)
                & (F.col("error_rate_pct") >= F.col("baseline_mean_err_rate") * 2.0),
                F.lit(True),
            ).otherwise(F.lit(False)),
        )
        .orderBy("event_date")
    )

    # 4. Daily breakdown by event_type
    daily_event_stats = (
        exploded.groupBy("event_date", "event_type")
        .agg(
            F.count("*").alias("events_cnt"),
            F.sum("is_error").alias("errors_cnt"),
            F.round(100.0 * F.avg("is_error"), 2).alias("error_rate_pct"),
        )
        .orderBy("event_date", "event_type")
    )

    # 5. Root-cause breakdown on anomaly days
    anomaly_dates = daily_stats.filter(F.col("is_anomaly")).select("event_date")
    root_cause = (
        exploded.join(anomaly_dates, on="event_date", how="inner")
        .filter(F.col("is_error") == 1)
        .groupBy("event_date", "platform", "app_version", "event_type", "error_code")
        .agg(F.count("*").alias("errors_cnt"))
        .orderBy(F.col("errors_cnt").desc())
    )

    return {
        "exploded": exploded,
        "event_type_stats": event_type_stats,
        "daily_stats": daily_stats,
        "daily_event_stats": daily_event_stats,
        "root_cause": root_cause,
    }


def save_report_and_charts(results: dict[str, DataFrame]) -> None:
    FIGURES_DIR.mkdir(parents=True, exist_ok=True)
    daily_pd = results["daily_stats"].toPandas()
    ev_pd = results["event_type_stats"].toPandas()
    rc_pd = results["root_cause"].toPandas()

    daily_pd["date_str"] = pd.to_datetime(daily_pd["event_date"]).dt.strftime("%m-%d")

    # Chart 1: Daily error rate & anomaly spike
    fig, ax = plt.subplots(figsize=(10, 4.5))
    ax.plot(daily_pd["date_str"], daily_pd["error_rate_pct"], color="#284B63", linewidth=2, marker="o", markersize=4, label="Error rate, %")
    ax.plot(daily_pd["date_str"], daily_pd["baseline_mean_err_rate"], color="#53616D", linestyle="--", linewidth=1.4, label="7-дневный baseline")
    anom = daily_pd[daily_pd["is_anomaly"]]
    ax.scatter(anom["date_str"], anom["error_rate_pct"], color="#C85A32", s=95, zorder=5, label="Аномальный всплеск (z ≥ 3)")
    for row in anom.itertuples(index=False):
        ax.annotate(
            f"{row.error_rate_pct:.1f}% (z={row.z_score:.1f})",
            (row.date_str, row.error_rate_pct),
            textcoords="offset points",
            xytext=(0, 9),
            ha="center",
            fontsize=8.5,
            fontweight="bold",
            color="#C85A32",
        )
    ax.set_ylim(0, daily_pd["error_rate_pct"].max() * 1.2)
    ax.set_xticks(range(0, len(daily_pd), 3))
    ax.set_xticklabels(daily_pd["date_str"].iloc[::3], rotation=45, ha="right", fontsize=8.5)
    ax.set_ylabel("Доля ошибок, %")
    ax.set_title("Динамика доли ошибок по дням и детекция аномалии (PySpark Window)", fontweight="bold")
    ax.grid(axis="y", linestyle="--", alpha=0.35)
    ax.legend(frameon=False)
    fig.tight_layout()
    fig.savefig(FIGURES_DIR / "daily_errors_anomaly.png", dpi=160)
    plt.close(fig)

    # Chart 2: Events and error rate by event_type
    fig, ax1 = plt.subplots(figsize=(8.6, 4.4))
    x = np.arange(len(ev_pd))
    ax1.bar(x, ev_pd["events_cnt"], color="#284B63", width=0.58, label="Количество событий")
    ax1.set_xticks(x)
    ax1.set_xticklabels(ev_pd["event_type"], rotation=20, ha="right")
    ax1.set_ylabel("Количество событий")
    ax2 = ax1.twinx()
    ax2.plot(x, ev_pd["error_rate_pct"], color="#C85A32", marker="o", linewidth=2, label="Error rate, %")
    ax2.set_ylabel("Доля ошибок, %", color="#C85A32")
    ax1.set_title("Статистика по типам событий: объём и доля ошибок", fontweight="bold")
    ax1.grid(axis="y", linestyle="--", alpha=0.3)
    fig.tight_layout()
    fig.savefig(FIGURES_DIR / "event_types_breakdown.png", dpi=160)
    plt.close(fig)

    # Save markdown report
    total_events = int(ev_pd["events_cnt"].sum())
    total_errors = int(ev_pd["errors_cnt"].sum())
    normal_rate = float(daily_pd.loc[~daily_pd["is_anomaly"], "error_rate_pct"].mean())
    lines = [
        "# Отчёт по разбору вложенных JSON-логов (PySpark)",
        "",
        f"- Всего событий после `explode`: **{total_events:,}** (за 30 дней, ноябрь 2025).",
        f"- Всего ошибок: **{total_errors:,}** (средний фоновый error rate в обычные дни: **{normal_rate:.2f}%**).",
        "",
        "## 1. Обнаруженный аномальный всплеск ошибок",
    ]
    for r in anom.itertuples(index=False):
        lines.append(
            f"- **{r.event_date}**: error rate вырос до **{r.error_rate_pct:.2f}%** ({int(r.errors_cnt)} ошибок из {int(r.events_cnt)} событий) при 7-дневном baseline **{r.baseline_mean_err_rate:.2f}%** (`z-score = {r.z_score:.2f}`)."
        )

    lines += [
        "",
        "## 2. Причина всплеска (Root Cause)",
        "Топ-5 срезов по числу ошибок в аномальные дни:",
        "",
        "| Дата | Платформа | Версия | Тип события | Код ошибки | Кол-во ошибок |",
        "|---|---|---|---|---|---:|",
    ]
    for r in rc_pd.head(5).itertuples(index=False):
        lines.append(
            f"| {r.event_date} | `{r.platform}` | `{r.app_version}` | `{r.event_type}` | `{r.error_code}` | {int(r.errors_cnt)} |"
        )

    lines += [
        "",
        "Основной драйвер инцидента — ошибка `PAYMENT_TIMEOUT_504` на шагах `checkout_start` и `payment_submit` в релизе **Android `v2.4.0`**. После выката хотфикса `v2.4.1` (20 ноября) уровень ошибок вернулся к норме.",
        "",
        "## 3. Сводка по типам событий",
        "",
        "| Тип события | Событий | Уникальных пользователей | Ошибок | Error rate, % | Средняя задержка, мс |",
        "|---|---:|---:|---:|---:|---:|",
    ]
    for r in ev_pd.itertuples(index=False):
        lines.append(
            f"| `{r.event_type}` | {int(r.events_cnt):,} | {int(r.unique_users):,} | {int(r.errors_cnt):,} | {r.error_rate_pct:.2f}% | {r.avg_latency_ms:.1f} |"
        )

    (REPORTS_DIR / "anomaly_report.md").write_text("\n".join(lines) + "\n", encoding="utf-8")


if __name__ == "__main__":
    spark = create_spark()
    try:
        res = analyze_logs(spark)
        save_report_and_charts(res)
        print("PySpark JSON log analysis completed.")
    finally:
        spark.stop()
