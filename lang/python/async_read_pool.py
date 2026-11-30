import asyncio
from collections import deque
from dataclasses import dataclass
from math import isfinite
from typing import Any

from psycopg import AsyncConnection, sql
from psycopg.pq import TransactionStatus


class ReadQueueFull(Exception):
    """The pool has admitted its maximum number of pending reads."""


class ReadPoolClosed(Exception):
    """The pool is no longer accepting reads."""


@dataclass(eq=False)
class _Read:
    statement: str
    parameters: tuple[Any, ...]
    await_token: str | None
    deadline: float
    reply: asyncio.Future


class AsyncReadPool:
    """Run independent, materialized reads on a fixed number of pgwire sessions."""

    def __init__(self, conninfo: str, *, connections: int, maximum_pending: int):
        if connections <= 0 or maximum_pending < 0:
            raise ValueError("connections must be positive and maximum_pending must be nonnegative")
        self._conninfo = conninfo
        self._connections = connections
        self._capacity = connections + maximum_pending
        self._pending: deque[_Read] = deque()
        self._available = asyncio.Event()
        self._active = 0
        self._started = False
        self._closed = False
        self._workers: list[asyncio.Task] = []

    async def __aenter__(self):
        if self._started or self._closed:
            raise ReadPoolClosed()
        self._started = True
        self._workers = [asyncio.create_task(self._run()) for _ in range(self._connections)]
        return self

    async def __aexit__(self, *_):
        self._closed = True
        while self._pending:
            read = self._pending.popleft()
            if not read.reply.done():
                read.reply.set_exception(ReadPoolClosed())
        for worker in self._workers:
            worker.cancel()
        await asyncio.gather(*self._workers, return_exceptions=True)

    async def read(
        self,
        statement: str,
        parameters: tuple[Any, ...] = (),
        *,
        timeout: float,
        await_token: str | None = None,
    ) -> list[tuple]:
        """Run one read-only SQL statement with a timeout in seconds."""
        if not self._started or self._closed:
            raise ReadPoolClosed()
        loop = asyncio.get_running_loop()
        if not isfinite(timeout):
            raise ValueError("timeout must be finite")
        deadline = loop.time() + timeout
        if not deadline > loop.time():
            raise TimeoutError()
        words = statement.split(maxsplit=1)
        if not words or words[0].upper() not in ("SELECT", "WITH", "VALUES"):
            raise ValueError("an independent read must start with SELECT, WITH or VALUES")
        if self._active + len(self._pending) >= self._capacity:
            raise ReadQueueFull()
        read = _Read(statement, parameters, await_token, deadline, loop.create_future())
        self._pending.append(read)
        self._available.set()
        try:
            async with asyncio.timeout_at(deadline):
                return await read.reply
        finally:
            if read in self._pending:
                self._pending.remove(read)

    async def _run(self):
        connection = None
        try:
            while True:
                await self._available.wait()
                if not self._pending:
                    self._available.clear()
                    continue
                read = self._pending.popleft()
                if read.reply.done():
                    continue
                if read.deadline <= asyncio.get_running_loop().time():
                    read.reply.set_exception(TimeoutError())
                    continue
                self._active += 1
                try:
                    if connection is None or connection.closed:
                        async with asyncio.timeout_at(read.deadline):
                            connection = await AsyncConnection.connect(self._conninfo, autocommit=True)

                    if read.reply.done():
                        continue
                    if read.deadline <= asyncio.get_running_loop().time():
                        read.reply.set_exception(TimeoutError())
                        continue
                    operation = asyncio.create_task(self._execute(connection, read))

                    def cancel_read(reply: asyncio.Future, operation=operation):
                        if reply.cancelled():
                            operation.cancel()

                    read.reply.add_done_callback(cancel_read)
                    rows = await operation
                    if not read.reply.done():
                        read.reply.set_result(rows)
                except asyncio.CancelledError:
                    if asyncio.current_task().cancelling():
                        if not read.reply.done():
                            read.reply.set_exception(ReadPoolClosed())
                        raise
                    if connection is not None:
                        await connection.close()
                        connection = None
                except Exception as error:
                    if not read.reply.done():
                        read.reply.set_exception(error)
                    if connection is not None:
                        await connection.close()
                        connection = None
                finally:
                    self._active -= 1
        finally:
            if connection is not None:
                await connection.close()

    @staticmethod
    async def _execute(connection: AsyncConnection, read: _Read) -> list[tuple]:
        begin = sql.SQL("BEGIN READ ONLY")
        if read.await_token is not None:
            begin = sql.SQL("BEGIN READ ONLY WITH (AWAIT_TOKEN = {})").format(sql.Literal(read.await_token))
        async with asyncio.timeout_at(read.deadline):
            async with connection.pipeline():
                await connection.execute(begin, prepare=False)
                cursor = await connection.execute(read.statement, read.parameters, prepare=False)
                await connection.execute("ROLLBACK", prepare=False)
            rows = await cursor.fetchall()
            if connection.info.transaction_status != TransactionStatus.IDLE:
                raise RuntimeError("an independent read left its connection in a transaction")
            return rows
