import json
import os
import time

from confluent_kafka import Consumer, KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

TOPIC = "airport-weather-observations"
INGEST_GROUP = "airport-weather-sqlite-v1"


def bootstrap_server():
    return os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")


def create_topic():
    admin = AdminClient({"bootstrap.servers": bootstrap_server(), "log_level": 0})
    for attempt in range(30):
        try:
            admin.create_topics(
                [NewTopic(TOPIC, num_partitions=4, replication_factor=1)],
                operation_timeout=5, request_timeout=6,
            )[TOPIC].result()
            return
        except KafkaException as exc:
            if exc.args[0].code() == KafkaError.TOPIC_ALREADY_EXISTS:
                return
            if attempt == 29:
                raise
            time.sleep(1)


def consume(group, db, store, stop=None):
    consumer = Consumer({
        "bootstrap.servers": bootstrap_server(),
        "group.id": group,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "allow.auto.create.topics": False,
    })
    consumer.subscribe([TOPIC])
    try:
        while stop is None or not stop.is_set():
            message = consumer.poll(1.0)
            if message is None:
                continue
            if message.error():
                if message.error().fatal():
                    raise KafkaException(message.error())
                print(f"{group}: {message.error()}", flush=True)
                continue
            with db:
                store(db, json.loads(message.value()))
            consumer.commit(message=message, asynchronous=False)
    finally:
        consumer.close()
