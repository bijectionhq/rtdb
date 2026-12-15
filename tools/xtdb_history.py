"""Replay visible bitemporal history from a quiescent XTDB into an empty RTDB."""
import argparse
import hashlib
import os
import math
import uuid
from collections import Counter, defaultdict
from datetime import date, datetime, timezone

import psycopg
from psycopg import sql


def identifier(table):
    parts = table.split(".")
    if len(parts) > 2 or not all(parts):
        raise ValueError("expected table or schema.table")
    return sql.Identifier("public", table) if len(parts) == 1 else sql.Identifier(*parts)


def instant(t):
    if not isinstance(t, datetime) or t.tzinfo is None:
        raise ValueError("expected timestamp with time zone")
    return sql.SQL("TIMESTAMP {}").format(sql.Literal(t.astimezone(timezone.utc).isoformat()))


def literal(value):
    if value is None or type(value) in (str, bool, int):
        return sql.Literal(value)
    if type(value) is float and math.isfinite(value):
        return sql.SQL("CAST({} AS DOUBLE PRECISION)").format(sql.Literal(str(value)))
    if isinstance(value, uuid.UUID):
        return sql.SQL("UUID {}").format(sql.Literal(str(value)))
    if isinstance(value, datetime):
        return instant(value)
    if isinstance(value, date):
        return sql.SQL("DATE {}").format(sql.Literal(value.isoformat()))
    if isinstance(value, list):
        return sql.SQL("[{}]").format(sql.SQL(",").join(map(literal, value)))
    if isinstance(value, dict):
        pairs = (sql.SQL("{}: {}").format(sql.Identifier(k), literal(v)) for k, v in sorted(value.items()))
        return sql.SQL("{{{}}}").format(sql.SQL(",").join(pairs))
    raise ValueError(f"unsupported document value {type(value).__name__}")


def fingerprint(value):
    if isinstance(value, dict):
        return tuple(sorted((k, fingerprint(v)) for k, v in value.items()))
    if isinstance(value, (list, tuple)):
        return type(value), tuple(map(fingerprint, value))
    return type(value), value


def read(conn, tables):
    rows = []
    for table in tables:
        query = sql.SQL("SELECT *, _valid_from, _valid_to, _system_from, _system_to "
                        "FROM {} FOR ALL VALID_TIME FOR ALL SYSTEM_TIME").format(identifier(table))
        cursor = conn.execute(query)
        columns = [c.name for c in cursor.description[:-4]]
        if len(set(columns)) != len(columns):
            raise ValueError("ambiguous column names")
        for record in cursor:
            doc = tuple(sorted((k, v) for k, v in zip(columns, record) if v is not None))
            if "_id" not in dict(doc):
                raise ValueError("missing document id")
            for _, value in doc:
                literal(value)
            rows.append((table, doc, *record[-4:]))
    return rows


def replay_plan(rows):
    events = defaultdict(lambda: ([], []))
    for table, doc, start, end, recorded, closed in rows:
        if (end is not None and end <= start) or (closed is not None and closed <= recorded):
            raise ValueError("invalid temporal interval")
        name = identifier(table)
        if closed is not None:
            until = sql.SQL(" TO {}").format(instant(end)) if end else sql.SQL("")
            delete = sql.SQL("DELETE FROM {} FOR PORTION OF VALID_TIME FROM {}{} WHERE _id = {}")
            events[closed][0].append(delete.format(name, instant(start), until, literal(dict(doc)["_id"])))
        keys = [sql.Identifier(k) for k, _ in doc] + [sql.Identifier("_valid_from")]
        values = [literal(v) for _, v in doc] + [instant(start)]
        if end is not None:
            keys.append(sql.Identifier("_valid_to"))
            values.append(instant(end))
        insert = sql.SQL("INSERT INTO {} ({}) VALUES ({})")
        events[recorded][1].append(insert.format(name, sql.SQL(",").join(keys), sql.SQL(",").join(values)))
    return [(t, deletes + inserts) for t, (deletes, inserts) in sorted(events.items())]


def timeline(tables):
    names = sorted(t if "." in t else "public." + t for t in tables)
    if len(set(names)) != len(names):
        raise ValueError("duplicate table")
    digest = hashlib.sha256("\0".join(names).encode()).hexdigest()[:32]
    return "xtdb_import_" + digest


def translate(rows, ticks, expected):
    ticks = sorted(ticks)
    if [source for target, source in ticks] != expected or len(dict(ticks)) != len(ticks):
        raise ValueError("timeline is incomplete, duplicated or out of order")
    mapping = dict(ticks)
    try:
        return [(name, doc, start, end, mapping[recorded], mapping[closed] if closed else None)
                for name, doc, start, end, recorded, closed in rows]
    except KeyError as error:
        raise ValueError("target has a version outside the imported timeline") from error


def migrate(source, target, tables, verify_only):
    clock = timeline(tables)
    with source.transaction():
        source.execute("SET TRANSACTION READ ONLY")
        rows = read(source, tables)
    plan = replay_plan(rows)
    existing = set(target.execute("SELECT table_schema, table_name FROM information_schema.tables").fetchall())
    present = [table for table in tables if tuple(("public." + table if "." not in table else table).split(".")) in existing]
    if not verify_only:
        if ("public", clock) in existing or read(target, present):
            raise ValueError("target tables and import timeline must be empty")
        marker = sql.SQL("INSERT INTO {} (_id, source_time) VALUES ({}, {})")
        for index, (timestamp, statements) in enumerate(plan):
            target.execute("BEGIN READ WRITE")
            try:
                target.execute(marker.format(identifier(clock), sql.Literal(index), instant(timestamp)))
                for statement in statements:
                    target.execute(statement)
                target.execute("COMMIT")
            except Exception:
                target.execute("ROLLBACK")
                raise
    ticks = target.execute(sql.SQL("SELECT _system_from, source_time FROM {} FOR ALL VALID_TIME FOR ALL SYSTEM_TIME")
                           .format(identifier(clock))).fetchall() if plan or ("public", clock) in existing else []
    populated = {r[0] for r in rows}.union(present)
    actual = translate(read(target, sorted(populated)), ticks, [t for t, _ in plan])
    if Counter(map(fingerprint, rows)) != Counter(map(fingerprint, actual)):
        raise ValueError(f"history differs after replay ({len(rows)} source, {len(actual)} target rows)")
    print(f"Verified {len(rows)} intervals across {len(tables)} tables")
    if plan:
        print(f"Source timestamps are mapped to writer-assigned system times in public.{clock}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--verify-only", action="store_true")
    parser.add_argument("tables", nargs="+")
    args = parser.parse_args()
    if len(set(args.tables)) != len(args.tables):
        parser.error("duplicate table")
    with (psycopg.connect(os.environ["XTDB_SOURCE"], autocommit=True, prepare_threshold=None) as source,
          psycopg.connect(os.environ["RTDB_TARGET"], autocommit=True, prepare_threshold=None) as target):
        migrate(source, target, args.tables, args.verify_only)
