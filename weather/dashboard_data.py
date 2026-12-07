import sqlite3
from contextlib import closing
from datetime import datetime, timedelta, timezone

import pandas as pd

from .db import database_path


def snapshot(minutes):
    path = database_path()
    if not path.exists():
        return None

    cutoff = (datetime.now(timezone.utc) - timedelta(minutes=minutes)).isoformat(
        timespec="milliseconds"
    )
    with closing(sqlite3.connect(f"{path.resolve().as_uri()}?mode=ro", uri=True)) as db:
        db.execute("BEGIN")
        tables = {name for (name,) in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if not {"observations", "gust_analysis"} <= tables:
            return None
        total, latest = db.execute(
            "SELECT COUNT(*), MAX(observed_at) FROM observations"
        ).fetchone()
        rows = pd.read_sql_query("""
            SELECT o.observed_at, o.airport, o.condition, o.air_temp_c, o.gust_kt,
                   o.visibility_km, o.rain_rate_mm_h, g.forecast_kt,
                   g.alert_threshold_kt, g.is_anomaly
            FROM observations AS o
            LEFT JOIN gust_analysis AS g ON g.event_id = o.event_id
            WHERE o.observed_at >= ?
            ORDER BY o.observed_at
        """, db, params=(cutoff,))
    rows["time"] = pd.to_datetime(rows["observed_at"], utc=True)
    return total, latest, rows
