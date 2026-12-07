# NYC Airport Weather Stream

This project simulates surface observations at JFK, LaGuardia, Newark, and Teterboro. The airports take turns reporting, with coastal exposure differences, persistent wind, and a shared weather regime that moves among fair, cloudy, shower, and squall conditions. The readings are synthetic.

## Start the ingestion pipeline

```bash
docker compose up --build
```

The producer sends one observation per second continuously. Kafka routes messages to `airport-weather-observations`. The Kafka key is the airport's ICAO identifier so observations from the same airport go to the same partition and retain their order. The `airport-weather-sqlite-v1` consumer group writes all event fields to the SQLite `observations` table.

```mermaid
flowchart LR
    A[Synthetic airport observations] --> B[Python producer]
    B --> C[Apache Kafka]
    C --> D[Ingest consumer]
    D --> E[(SQLite observations)]
```

To check that the database is growing, run this command twice several seconds apart:

```bash
docker compose exec ingest python -c "from weather.db import connect; print(connect().execute('SELECT COUNT(*) FROM observations').fetchone()[0])"
```

Stop the services with `docker compose down`. The named volumes retain Kafka and SQLite data.
