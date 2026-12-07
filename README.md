# NYC Airport Weather Stream

**Live dashboard:** [NYC Airport Weather Stream](https://ids706-week13-kiab5agnx5tddspjd2jwft.streamlit.app/)

Streamlit Community Cloud runs Kafka, the producer, both consumers, and the dashboard. The page refreshes every two seconds. If the host has put the idle app to sleep, use its wake button to resume the stream. The saved example run is also available. [Dashboard snapshot](https://xuxingcheng.github.io/IDS706-Week13/snapshot.html)

The dashboard shows how visibility and surface gusts change as simulated weather changes across the New York metro area. JFK, LaGuardia, Newark, and Teterboro take turns reporting. A shared weather regime produces stretches of fair, cloudy, shower, and squall conditions. Station exposure affects wind, while squalls tend to bring stronger gusts, more rain, and lower visibility. The readings are synthetic.

## Run locally

From the repository root, with Docker and Docker Compose installed:

```bash
docker compose up --build
```

Open [localhost:8501](http://localhost:8501). The page refreshes every two seconds. Allow roughly 35 seconds for the airport gust models to warm up. Use the airport selector to compare observed gusts against the expected gust and alert threshold. The visibility and weather-condition charts show all four airports.

The producer sends a new observation about every second and keeps running until stopped. Copy `.env.example` to `.env` if you want to adjust the event interval or dashboard port. No API keys are needed.

## Pipeline

```mermaid
flowchart LR
    A[Synthetic airport observations] --> B[Python producer]
    B --> C[Apache Kafka: airport-weather-observations]
    C --> D[Ingest consumer group]
    C --> F[Gust model consumer group]
    D --> E[(SQLite observations)]
    F --> G[(SQLite gust_analysis)]
    E --> H[Streamlit dashboard]
    G --> H
```

The Kafka key is the airport's ICAO identifier, so each airport's observations stay in the same partition and are read in order. The ingest group, `airport-weather-sqlite-v1`, stores all ten fields in `observations`: event UUID, UTC timestamp, airport, condition, air temperature, relative humidity, sustained wind, gust, visibility, and rain rate. The independent group `airport-weather-gust-model-v1` writes one result per event to `gust_analysis`. Both groups commit Kafka offsets after their database writes. The event UUID makes replays safe.

### Sequential gust model

Each airport has its own exponentially weighted forecast of the next gust and a running estimate of the forecast error. After the first eight readings at an airport, the consumer compares each new gust against the previous forecast plus 2.5 error scales. The error scale has a 4 kt minimum. The model stores the result before moving on to the next reading, and caps each update so a single spike has limited influence on later forecasts. Red diamonds in the gust chart mark flagged readings. A rapid shift into a squall can raise several flags while the forecast catches up. These flags describe changes in the simulated stream.

## Verify the stream

In a 5-minute, 30-second run at the default pace, both SQLite tables grew from 34 to 363 rows. At the end, the gust model had scored 331 observations and flagged 12. The public dashboard count advanced without a manual reload.

Run the following twice, several seconds apart. Both counts should increase independently as their consumers process new observations.

```bash
docker compose exec ingest python -c "from weather.db import connect; db = connect(); print(db.execute('SELECT (SELECT COUNT(*) FROM observations), (SELECT COUNT(*) FROM gust_analysis)').fetchone()[:])"
```

Run the storage and model replay checks with `python -m unittest discover -s tests` after installing `requirements.txt`. Stop the stack with `docker compose down`. The named volumes retain Kafka and SQLite data.

## Hosted setup

Deploy `streamlit_app.py` on Streamlit Community Cloud with Python 3.12. On its first launch, the app downloads and verifies the Apache Kafka and Java 17 runtime archives. It starts a Kafka broker on loopback and runs the same producer and both consumers on the cloud host. The app stores SQLite in its runtime, so a host rebuild can reset its history. Streamlit Community Cloud may put the app to sleep when it is idle. A visitor can wake it from the app page.
