import math
import random
from dataclasses import dataclass
from datetime import datetime, timezone
from uuid import uuid4


@dataclass
class Station:
    airport: str
    exposure: float
    temperature_bias: float
    wind_memory: float = 0.0


class WeatherSource:
    """Generate coastal airport observations with persistent weather regimes."""

    def __init__(self):
        self.stations = [
            Station("KJFK", 3.0, 0.0),
            Station("KLGA", 1.5, 0.8),
            Station("KEWR", 0.0, 1.1),
            Station("KTEB", -1.0, -0.6),
        ]
        self.step = 0
        self.regime = "Fair"
        self.regime_remaining = random.randint(6, 12)

    def next_event(self):
        station = self.stations[self.step % len(self.stations)]
        observed_at = datetime.now(timezone.utc)
        self.step += 1
        if self.step % len(self.stations) == 1:
            self.regime_remaining -= 1
            if self.regime_remaining == 0:
                transitions = {
                    "Fair": ("Cloudy", "Showers"),
                    "Cloudy": ("Showers", "Fair"),
                    "Showers": ("Squall", "Cloudy"),
                    "Squall": ("Showers", "Cloudy"),
                }
                self.regime = random.choices(transitions[self.regime], (3, 2))[0]
                self.regime_remaining = (
                    random.randint(4, 8) if self.regime == "Squall" else random.randint(7, 18)
                )

        wind_base, temperature_shift, humidity, visibility = {
            "Fair": (8, 1, 57, 16),
            "Cloudy": (11, 0, 73, 13),
            "Showers": (15, -2, 88, 8),
            "Squall": (25, -3, 94, 3),
        }[self.regime]
        station.wind_memory = 0.65 * station.wind_memory + random.gauss(0, 1.7)
        wind = max(0, wind_base + station.exposure + station.wind_memory)
        gust = wind + random.gammavariate(2.0, 2.6 if self.regime == "Squall" else 1.7)
        temperature = 13 + 3.5 * math.sin(self.step / 75) + station.temperature_bias
        rainfall = (
            random.gammavariate(2.0, 3.0 if self.regime == "Squall" else 0.9)
            if self.regime in {"Showers", "Squall"}
            else 0
        )
        return {
            "event_id": str(uuid4()),
            "observed_at": observed_at.isoformat(timespec="milliseconds"),
            "airport": station.airport,
            "condition": self.regime,
            "air_temp_c": round(temperature + temperature_shift + random.gauss(0, 0.45), 1),
            "relative_humidity_pct": round(min(100, max(0, humidity + random.gauss(0, 2.5))), 1),
            "wind_speed_kt": round(wind, 1),
            "gust_kt": round(gust, 1),
            "visibility_km": round(max(0.3, visibility + random.gauss(0, 1.1)), 1),
            "rain_rate_mm_h": round(rainfall, 2),
        }
