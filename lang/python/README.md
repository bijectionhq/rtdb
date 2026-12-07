# RTDB Python client driver acceptance suite

These tests exercise RTDB over PostgreSQL wire (`psycopg`) and Arrow Flight SQL (`adbc-driver-flightsql`) as part of the `rtdb-acceptance` client-drivers tier.

## Setup

```shell
poetry install
```

## Running

Set `PG_HOST`, `PG_PORT`, `FLIGHT_SQL_HOST`, and `FLIGHT_SQL_PORT` to point at an RTDB instance:

```shell
PG_HOST=127.0.0.1 PG_PORT=5432 poetry run pytest
```
