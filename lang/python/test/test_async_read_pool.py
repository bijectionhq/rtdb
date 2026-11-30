import asyncio
import os
from uuid import uuid4

import pytest
from psycopg import AsyncConnection

from async_read_pool import AsyncReadPool, ReadPoolClosed, ReadQueueFull


class Connection:
    def __init__(self, index):
        self.index = index
        self.closed = False

    async def close(self):
        self.closed = True


def install_transport(monkeypatch, execute):
    connections = []

    async def connect(*_, **__):
        connection = Connection(len(connections))
        connections.append(connection)
        return connection

    monkeypatch.setattr("async_read_pool.AsyncConnection.connect", connect)
    monkeypatch.setattr(AsyncReadPool, "_execute", staticmethod(execute))
    return connections


def test_held_session_does_not_receive_queued_reads(monkeypatch):
    async def scenario():
        held = asyncio.Event()
        release = asyncio.Event()

        async def execute(connection, read):
            if read.parameters == (0,):
                held.set()
                await release.wait()
            return [(connection.index, *read.parameters)]

        install_transport(monkeypatch, execute)
        async with AsyncReadPool("dbname=xtdb", connections=2, maximum_pending=2) as pool:
            slow = asyncio.create_task(pool.read("SELECT %s", (0,), timeout=5))
            await held.wait()
            first = await pool.read("SELECT %s", (1,), timeout=1)
            second = await pool.read("SELECT %s", (2,), timeout=1)
            assert first == [(1, 1)]
            assert second == [(1, 2)]
            release.set()
            assert await slow == [(0, 0)]

    asyncio.run(scenario())


def test_expiry_and_overload_do_not_run_queued_sql(monkeypatch):
    async def scenario():
        started = asyncio.Event()
        release = asyncio.Event()
        executed = []

        async def execute(connection, read):
            executed.append(read.parameters)
            started.set()
            await release.wait()
            return [read.parameters]

        install_transport(monkeypatch, execute)
        async with AsyncReadPool("dbname=xtdb", connections=1, maximum_pending=1) as pool:
            slow = asyncio.create_task(pool.read("SELECT %s", (0,), timeout=5))
            await started.wait()
            waiting = asyncio.create_task(pool.read("SELECT %s", (1,), timeout=0.05))
            await asyncio.sleep(0)
            with pytest.raises(ReadQueueFull):
                await pool.read("SELECT %s", (2,), timeout=1)
            with pytest.raises(TimeoutError):
                await waiting
            release.set()
            assert await slow == [(0,)]
            assert executed == [(0,)]

    asyncio.run(scenario())


def test_in_flight_timeout_discards_the_session_after_cleanup(monkeypatch):
    async def scenario():
        cleaning = asyncio.Event()
        cleaned = asyncio.Event()

        async def execute(connection, read):
            if read.parameters == (0,):
                try:
                    await asyncio.Future()
                finally:
                    cleaning.set()
                    await cleaned.wait()
            return [(connection.index, read.await_token)]

        connections = install_transport(monkeypatch, execute)
        async with AsyncReadPool("dbname=xtdb", connections=1, maximum_pending=1) as pool:
            with pytest.raises(TimeoutError):
                await pool.read("SELECT %s", (0,), timeout=0.05)
            await cleaning.wait()
            next_read = asyncio.create_task(pool.read("SELECT 1", timeout=1, await_token="causal"))
            await asyncio.sleep(0)
            assert not next_read.done()
            cleaned.set()
            assert await next_read == [(1, "causal")]
            assert connections[0].closed
        with pytest.raises(ReadPoolClosed):
            await pool.read("SELECT 1", timeout=1)

    asyncio.run(scenario())


@pytest.mark.skipif("RTDB_CLIENT_TEST_DSN" not in os.environ, reason="requires an RTDB pgwire endpoint")
def test_pooled_pgwire_reads_observe_the_await_token_and_reuse_sessions():
    async def scenario():
        conninfo = os.environ["RTDB_CLIENT_TEST_DSN"]
        row_id = uuid4()
        async with await AsyncConnection.connect(conninfo, autocommit=True) as writer:
            await writer.execute("INSERT INTO read_pool_test (_id, read_value) VALUES (%s, 42)", (row_id,))
            token, = await (await writer.execute("SHOW AWAIT_TOKEN")).fetchone()
            assert token

        async with AsyncReadPool(conninfo, connections=2, maximum_pending=2) as pool:
            rows, constant = await asyncio.gather(
                pool.read("SELECT read_value FROM read_pool_test WHERE _id = %s", (row_id,), timeout=3, await_token=token),
                pool.read("SELECT 2", timeout=3),
            )
            assert rows == [(42,)]
            assert constant == [(2,)]
            for value in range(12):
                assert await pool.read("SELECT %s", (value,), timeout=3) == [(value,)]

    asyncio.run(scenario())
