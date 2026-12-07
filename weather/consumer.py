from contextlib import closing

from .db import connect, init_observations, store_observation
from .kafka_io import INGEST_GROUP, consume


def run(stop=None):
    with closing(connect()) as db:
        init_observations(db)
        consume(INGEST_GROUP, db, store_observation, stop)


if __name__ == "__main__":
    run()
