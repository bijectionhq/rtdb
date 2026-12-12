"""Database selection shared by the wire driver fixtures."""

from itertools import count
import os
import uuid


fixture_databases = count(1)


def fresh_database():
    if os.getenv("RTDB_ACCEPTANCE_ISOLATION") == "1":
        return f"rtdb_case_{next(fixture_databases)}"
    return str(uuid.uuid4())
