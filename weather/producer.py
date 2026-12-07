import json
import math
import os
import time

from confluent_kafka import KafkaException, Producer

from .kafka_io import TOPIC, bootstrap_server, create_topic
from .source import WeatherSource


def run(stop=None):
    interval = float(os.environ.get("EVENT_INTERVAL_SECONDS", "1"))
    if not math.isfinite(interval) or interval <= 0:
        raise ValueError("EVENT_INTERVAL_SECONDS must be a positive, finite number")

    create_topic()
    producer = Producer({
        "bootstrap.servers": bootstrap_server(),
        "enable.idempotence": True,
        "delivery.timeout.ms": 15000,
    })
    source = WeatherSource()
    errors = []

    def on_delivery(error, _message):
        if error is not None:
            errors.append(error)

    while stop is None or not stop.is_set():
        start = time.monotonic()
        event = source.next_event()
        producer.produce(
            TOPIC,
            key=event["airport"].encode(),
            value=json.dumps(event).encode(),
            on_delivery=on_delivery,
        )
        if producer.flush(20):
            raise TimeoutError("Kafka did not acknowledge the queued observation")
        if errors:
            raise KafkaException(errors[0])
        wait = max(0, interval - (time.monotonic() - start))
        if stop is None:
            time.sleep(wait)
        else:
            stop.wait(wait)


if __name__ == "__main__":
    run()
