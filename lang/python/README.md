# RTDB Python client driver acceptance suite

These tests exercise RTDB over PostgreSQL wire (`psycopg`) and Arrow Flight SQL (`adbc-driver-flightsql`) as part of the `rtdb-acceptance` client-drivers tier.

## Setup

```shell
poetry install
```

## Running

For Flight SQL through the edge, set `PG_HOST` to the pool DNS name and `PG_PORT` to the shared TLS port (default 5432).
Set `RTDB_CLIENT_CA`, `RTDB_CLIENT_CERT` and `RTDB_CLIENT_KEY` to the PEM paths for server trust, the workload certificate chain and its key.
The ADBC driver uses TLS with ALPN `h2` and names the first DNS label as its pool on each RPC.

For local plaintext fixtures, use the pgwire and gRPC loopback sockets:

```shell
PG_HOST=127.0.0.1 PG_PORT=5432 RTDB_LOCAL_GRPC=127.0.0.1:50051 poetry run pytest
```
