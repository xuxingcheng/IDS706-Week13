import os
import sqlite3
from pathlib import Path

EVENT_FIELDS = (
    "event_id", "observed_at", "airport", "condition", "air_temp_c",
    "relative_humidity_pct", "wind_speed_kt", "gust_kt", "visibility_km", "rain_rate_mm_h",
)


def database_path():
    return Path(os.environ.get("WEATHER_DB", "data/weather.sqlite3"))


def connect():
    path = database_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(path, timeout=15)
    db.row_factory = sqlite3.Row
    return db


def init_observations(db):
    db.execute("PRAGMA journal_mode = WAL")
    db.executescript("""
        CREATE TABLE IF NOT EXISTS observations (
            event_id TEXT PRIMARY KEY NOT NULL,
            observed_at TEXT NOT NULL,
            airport TEXT NOT NULL,
            condition TEXT NOT NULL,
            air_temp_c REAL NOT NULL,
            relative_humidity_pct REAL NOT NULL,
            wind_speed_kt REAL NOT NULL,
            gust_kt REAL NOT NULL,
            visibility_km REAL NOT NULL,
            rain_rate_mm_h REAL NOT NULL
        );
        CREATE INDEX IF NOT EXISTS observations_time ON observations(observed_at);
        CREATE INDEX IF NOT EXISTS observations_airport_time
            ON observations(airport, observed_at);
    """)


def store_observation(db, event):
    db.execute("""
        INSERT INTO observations (
            event_id, observed_at, airport, condition, air_temp_c, relative_humidity_pct,
            wind_speed_kt, gust_kt, visibility_km, rain_rate_mm_h
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(event_id) DO NOTHING
    """, [event[field] for field in EVENT_FIELDS])
