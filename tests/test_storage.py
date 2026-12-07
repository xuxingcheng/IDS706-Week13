import sqlite3
import unittest
from contextlib import closing

from weather.analytics import WARMUP, init_analysis, store_analysis
from weather.db import EVENT_FIELDS, init_observations, store_observation
from weather.source import WeatherSource


class StorageTest(unittest.TestCase):
    def test_replayed_observation_is_stored_once_and_keeps_all_fields(self):
        event = WeatherSource().next_event()
        with closing(sqlite3.connect(":memory:")) as db:
            init_observations(db)
            with db:
                store_observation(db, event)
                store_observation(db, event)
            self.assertEqual(
                db.execute("SELECT * FROM observations").fetchall(),
                [tuple(event[field] for field in EVENT_FIELDS)],
            )

    def test_model_scores_against_earlier_gusts_and_ignores_replays(self):
        with closing(sqlite3.connect(":memory:")) as db:
            init_analysis(db)
            for index in range(WARMUP):
                with db:
                    store_analysis(db, self.event(str(index), "KJFK", 12))
            with db:
                store_analysis(db, self.event("spike", "KJFK", 32))
            with db:
                store_analysis(db, self.event("spike", "KJFK", 32))
            with db:
                store_analysis(db, self.event("first-klga", "KLGA", 32))

            results = db.execute("""
                SELECT event_id, forecast_kt, alert_threshold_kt, is_anomaly, sample_count
                FROM gust_analysis WHERE event_id IN ('spike', 'first-klga') ORDER BY event_id
            """).fetchall()
            self.assertEqual(results, [
                ("first-klga", None, None, 0, 1),
                ("spike", 12.0, 22.0, 1, WARMUP + 1),
            ])
            self.assertEqual(db.execute("SELECT COUNT(*) FROM gust_analysis").fetchone()[0], WARMUP + 2)

    @staticmethod
    def event(event_id, airport, gust):
        return {
            "event_id": event_id,
            "observed_at": "2026-12-07T12:00:00.000+00:00",
            "airport": airport,
            "gust_kt": gust,
        }


if __name__ == "__main__":
    unittest.main()
