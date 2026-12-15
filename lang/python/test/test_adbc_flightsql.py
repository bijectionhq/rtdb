import ipaddress
import os
from pathlib import Path
from fixture_database import fresh_database

import adbc_driver_flightsql.dbapi as flightsql
import pyarrow as pa


def connect(db_name, *, autocommit=False, **db_kwargs):
    if local := os.getenv('RTDB_LOCAL_GRPC'):
        host, _ = local.rsplit(':', 1)
        if not ipaddress.ip_address(host.strip('[]')).is_loopback:
            raise ValueError('RTDB_LOCAL_GRPC must be loopback')
        uri = f'grpc://{local}'
    else:
        host = os.environ['PG_HOST']
        port = os.getenv('PG_PORT', '5432')
        uri = f'grpc+tls://{host}:{port}'
        pool = host.split('.')[0].lower()
        if not pool.isascii() or not 1 <= len(pool) <= 63:
            raise ValueError('Expected a pool DNS label')
        # PoolTarget.pool is protobuf field 1, with a one-byte length for a DNS label.
        db_kwargs['adbc.flight.sql.rpc.call_header.x-rtdb-pool-target-bin'] = '\x0a' + chr(len(pool)) + pool
        for option, name in [('tls_root_certs', 'CA'), ('mtls_cert_chain', 'CERT'), ('mtls_private_key', 'KEY')]:
            db_kwargs[f'adbc.flight.sql.client_option.{option}'] = Path(os.environ[f'RTDB_CLIENT_{name}']).read_text()
    return flightsql.connect(
        uri,
        autocommit=autocommit,
        db_kwargs={
            'adbc.flight.sql.rpc.call_header.x-rtdb-database': db_name,
            'adbc.flight.sql.rpc.with_cookie_middleware': 'true',
            **db_kwargs,
        },
    )


def test_ingest_creates_a_table_on_a_fresh_database():
    with connect(fresh_database(), autocommit=True) as conn, conn.cursor() as cur:
        cur.adbc_ingest('foo', pa.table({'_id': [1, 2], 'v': ['a', 'b']}), mode='create_append')

        cur.execute('SELECT _id, v FROM foo ORDER BY _id')
        assert cur.fetch_arrow_table().to_pylist() == [{'_id': 1, 'v': 'a'}, {'_id': 2, 'v': 'b'}]


def test_executemany_of_a_parameterised_insert_lands():
    with connect(fresh_database()) as conn, conn.cursor() as cur:
        cur.executemany('INSERT INTO foo (_id, v) VALUES (?, ?)', [(1, 'a'), (2, 'b')])
        conn.commit()

        cur.execute('SELECT _id, v FROM foo ORDER BY _id')
        assert cur.fetch_arrow_table().to_pylist() == [{'_id': 1, 'v': 'a'}, {'_id': 2, 'v': 'b'}]


def test_execute_of_a_literal_insert_lands():
    with connect(fresh_database()) as conn, conn.cursor() as cur:
        cur.execute("INSERT INTO foo (_id, v) VALUES (1, 'a')")
        conn.commit()

        cur.execute('SELECT _id, v FROM foo')
        assert cur.fetch_arrow_table().to_pylist() == [{'_id': 1, 'v': 'a'}]


def test_execute_of_a_parameterised_insert_lands():
    with connect(fresh_database()) as conn, conn.cursor() as cur:
        cur.execute('INSERT INTO foo (_id, v) VALUES (?, ?)', (1, 'a'))
        conn.commit()

        cur.execute('SELECT _id, v FROM foo')
        assert cur.fetch_arrow_table().to_pylist() == [{'_id': 1, 'v': 'a'}]


def test_execute_of_set_time_zone_takes_effect():
    with connect(fresh_database()) as conn, conn.cursor() as cur:
        cur.execute("SET TIME ZONE 'Europe/London'")
        cur.execute('SHOW TIME ZONE')
        assert cur.fetchall() == [('Europe/London',)]

        cur.execute('SET TIME ZONE ?', ('America/New_York',))
        cur.execute('SHOW TIME ZONE')
        assert cur.fetchall() == [('America/New_York',)]
