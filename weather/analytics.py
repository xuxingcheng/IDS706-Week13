import math
from contextlib import closing

from .db import connect
from .kafka_io import consume

GROUP = "airport-weather-gust-model-v1"
ALPHA = 0.15
WARMUP = 8
MIN_ERROR_SCALE_KT = 4.0
ALERT_SIGMAS = 2.5


def init_analysis(db):
    db.executescript("""
        CREATE TABLE IF NOT EXISTS gust_analysis (
            event_id TEXT PRIMARY KEY NOT NULL,
            observed_at TEXT NOT NULL,
            airport TEXT NOT NULL,
            gust_kt REAL NOT NULL,
            forecast_kt REAL,
            alert_threshold_kt REAL,
            is_anomaly INTEGER NOT NULL,
            baseline_kt REAL NOT NULL,
            error_variance REAL NOT NULL,
            sample_count INTEGER NOT NULL
        );
        CREATE INDEX IF NOT EXISTS gust_analysis_airport_order
            ON gust_analysis(airport, sample_count DESC);
    """)


def store_analysis(db, event):
    # Serialize the state read and append so a retried message cannot advance the model twice.
    db.execute("BEGIN IMMEDIATE")
    if db.execute(
        "SELECT 1 FROM gust_analysis WHERE event_id = ?", (event["event_id"],)
    ).fetchone():
        return

    airport = event["airport"]
    gust = event["gust_kt"]
    previous = db.execute("""
        SELECT baseline_kt, error_variance, sample_count
        FROM gust_analysis WHERE airport = ? ORDER BY sample_count DESC LIMIT 1
    """, (airport,)).fetchone()

    sample_count = 1
    forecast = threshold = None
    anomaly = False
    baseline = gust
    variance = MIN_ERROR_SCALE_KT ** 2

    if previous:
        prior_baseline, prior_variance, prior_count = previous
        sample_count = prior_count + 1
        error = gust - prior_baseline
        scale = max(MIN_ERROR_SCALE_KT, math.sqrt(prior_variance))
        if prior_count >= WARMUP:
            forecast = prior_baseline
            threshold = forecast + ALERT_SIGMAS * scale
            anomaly = gust >= threshold
        # Cap both updates so a spike cannot immediately reset the expected gust or its scale.
        clipped_error = min(scale, max(-scale, error))
        baseline = prior_baseline + ALPHA * clipped_error
        variance = (1 - ALPHA) * prior_variance + ALPHA * min(error ** 2, (2 * scale) ** 2)

    db.execute("""
        INSERT INTO gust_analysis (
            event_id, observed_at, airport, gust_kt, forecast_kt, alert_threshold_kt,
            is_anomaly, baseline_kt, error_variance, sample_count
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    """, (
        event["event_id"], event["observed_at"], airport, gust, forecast,
        threshold, anomaly, baseline, variance, sample_count,
    ))


def run():
    with closing(connect()) as db:
        init_analysis(db)
        consume(GROUP, db, store_analysis)


if __name__ == "__main__":
    run()
