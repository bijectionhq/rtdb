"""Replay visible bitemporal history from a quiescent XTDB into an empty RTDB."""
import argparse
import hashlib
import json
import sqlite3
import os
import math
import uuid
from contextlib import closing
from datetime import date, datetime, time, timezone
from decimal import Decimal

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
    if isinstance(value, bytes):
        return sql.SQL("CAST({} AS BYTEA)").format(sql.Literal(value.hex()))
    if type(value) is float and math.isfinite(value):
        return sql.SQL("CAST({} AS DOUBLE PRECISION)").format(sql.Literal(str(value)))
    if isinstance(value, Decimal) and value.is_finite():
        _, digits, exponent = value.as_tuple()
        scale = max(-exponent, 0)
        precision = max(scale, len(digits) + max(exponent, 0))
        if precision > 64:
            raise ValueError("decimal exceeds RTDB's 64-digit precision")
        return sql.SQL("CAST({} AS DECIMAL({},{}))").format(
            sql.Literal(format(value, "f")), sql.Literal(precision), sql.Literal(scale))
    if isinstance(value, uuid.UUID):
        return sql.SQL("UUID {}").format(sql.Literal(str(value)))
    if isinstance(value, datetime):
        if value.tzinfo is None:
            return sql.SQL("TIMESTAMP {}").format(sql.Literal(value.isoformat()))
        return instant(value)
    if isinstance(value, time) and value.tzinfo is None:
        return sql.SQL("TIME {}").format(sql.Literal(value.isoformat()))
    if isinstance(value, date):
        return sql.SQL("DATE {}").format(sql.Literal(value.isoformat()))
    if isinstance(value, list):
        return sql.SQL("[{}]").format(sql.SQL(",").join(map(literal, value)))
    if isinstance(value, dict):
        pairs = (sql.SQL("{}: {}").format(sql.Identifier(k), literal(v)) for k, v in sorted(value.items()))
        return sql.SQL("{{{}}}").format(sql.SQL(",").join(pairs))
    raise ValueError(f"unsupported document value {type(value).__name__}")


def stamp(value):
    if value is None:
        return None
    if not isinstance(value, datetime) or value.tzinfo is None:
        raise ValueError("expected timestamp with time zone")
    return value.astimezone(timezone.utc).isoformat(timespec="microseconds")


def fingerprint(value):
    if isinstance(value, dict):
        return ["object", sorted((k, fingerprint(v)) for k, v in value.items())]
    if isinstance(value, (list, tuple)):
        return [type(value).__name__, list(map(fingerprint, value))]
    if isinstance(value, datetime):
        if value.tzinfo is None:
            return ["local_timestamp", value.isoformat(timespec="microseconds")]
        return ["datetime", stamp(value)]
    return [type(value).__name__, str(value)]


def read(conn, tables):
    for table in tables:
        query = sql.SQL("SELECT *, _valid_from, _valid_to, _system_from, _system_to "
                        "FROM {} FOR ALL VALID_TIME FOR ALL SYSTEM_TIME").format(identifier(table))
        with conn.cursor() as cursor, closing(cursor.stream(query)) as records:
            columns = None
            for record in records:
                if columns is None:
                    columns = [c.name for c in cursor.description[:-4]]
                    if len(set(columns)) != len(columns):
                        raise ValueError("ambiguous column names")
                doc = tuple(sorted((k, v) for k, v in zip(columns, record) if v is not None))
                if "_id" not in dict(doc):
                    raise ValueError("missing document id")
                yield table, doc, *record[-4:]


def statements(table, doc, start, end, recorded, closed):
    if (end is not None and end <= start) or (closed is not None and closed <= recorded):
        raise ValueError("invalid temporal interval")
    name = identifier(table)
    if closed is not None:
        until = sql.SQL(" TO {}").format(instant(end)) if end else sql.SQL("")
        delete = sql.SQL("DELETE FROM {} FOR PORTION OF VALID_TIME FROM {}{} WHERE _id = {}")
        yield stamp(closed), 0, delete.format(name, instant(start), until, literal(dict(doc)["_id"]))
    keys = [sql.Identifier(k) for k, _ in doc] + [sql.Identifier("_valid_from")]
    values = [literal(v) for _, v in doc] + [instant(start)]
    if end is not None:
        keys.append(sql.Identifier("_valid_to"))
        values.append(instant(end))
    insert = sql.SQL("INSERT INTO {} ({}) VALUES ({})")
    yield stamp(recorded), 1, insert.format(name, sql.SQL(",").join(keys), sql.SQL(",").join(values))


def row_key(row):
    return json.dumps(fingerprint(row[:4]), separators=(",", ":"))


def replay_plan(db, rows, target):
    db.executescript("""
        CREATE TABLE events (tick TEXT NOT NULL, phase INTEGER, statement TEXT);
        CREATE INDEX event_order ON events(tick, phase);
        CREATE TABLE history (document TEXT, recorded TEXT NOT NULL, closed TEXT);
        CREATE TABLE mapping (target TEXT PRIMARY KEY, source TEXT NOT NULL) WITHOUT ROWID;
        CREATE TABLE balance (document TEXT, recorded TEXT, closed TEXT, count INTEGER,
                              PRIMARY KEY(document, recorded, closed)) WITHOUT ROWID;
    """)
    populated = set()
    for row in rows:
        populated.add(row[0])
        for tick, phase, statement in statements(*row):
            db.execute("INSERT INTO events VALUES (?,?,?)", (tick, phase, statement.as_string(target)))
        db.execute("INSERT INTO history VALUES (?,?,?)", (row_key(row), stamp(row[4]), stamp(row[5])))
    db.commit()
    return populated


def source_ticks(db, offset=0):
    query = "SELECT DISTINCT tick FROM events ORDER BY tick LIMIT -1 OFFSET ?"
    for tick, in db.execute(query, (offset,)):
        yield tick


def timeline(tables):
    names = sorted(t if "." in t else "public." + t for t in tables)
    if len(set(names)) != len(names):
        raise ValueError("duplicate table")
    digest = hashlib.sha256("\0".join(names).encode()).hexdigest()[:32]
    return "xtdb_import_" + digest


def checkpoints(target, clock):
    query = sql.SQL("SELECT _id, _system_from, source_time, _system_to FROM {} "
                    "FOR ALL VALID_TIME FOR ALL SYSTEM_TIME ORDER BY _system_from")
    previous_target = previous_source = None
    with target.cursor() as cursor, closing(cursor.stream(query.format(identifier(clock)))) as records:
        for index, (key, recorded, source, closed) in enumerate(records):
            if type(key) is not int or key != index or closed is not None:
                raise ValueError("import timeline has been edited")
            target_at, source_at = stamp(recorded), stamp(source)
            if target_at is None or source_at is None:
                raise ValueError("missing import timestamp")
            if index and (target_at <= previous_target or source_at <= previous_source):
                raise ValueError("import timeline is duplicated or out of order")
            yield target_at, source_at
            previous_target, previous_source = target_at, source_at


def stage_mapping(db, ticks, *, complete):
    db.execute("DELETE FROM mapping")
    expected = source_ticks(db)
    n, cutoff = 0, None
    for target_at, source_at in ticks:
        if next(expected, None) != source_at:
            raise ValueError("timeline differs from the source")
        db.execute("INSERT INTO mapping VALUES (?,?)", (target_at, source_at))
        n += 1
        cutoff = source_at
    if complete and next(expected, None) is not None:
        raise ValueError("incomplete import timeline")
    return n, cutoff


def mapped_time(db, instant):
    row = db.execute("SELECT source FROM mapping WHERE target=?", (stamp(instant),)).fetchone()
    if row is None:
        raise ValueError("target has a version outside the imported timeline")
    return row[0]


def verify_prefix(db, actual, ticks, *, complete=False):
    """Balance each typed interval against the committed prefix, including duplicates."""
    n, cutoff = stage_mapping(db, ticks, complete=complete)
    db.execute("DELETE FROM balance")
    db.execute("""
        INSERT INTO balance
        SELECT document, recorded, CASE WHEN closed <= ? THEN closed ELSE '' END AS until, COUNT(*)
        FROM history WHERE recorded <= ? GROUP BY document, recorded, until
    """, (cutoff, cutoff))
    for row in actual:
        recorded = mapped_time(db, row[4])
        closed = mapped_time(db, row[5]) if row[5] is not None else ""
        updated = db.execute("UPDATE balance SET count=count-1 WHERE document=? AND recorded=? AND closed=? AND count>0",
                             (row_key(row), recorded, closed))
        if not updated.rowcount:
            raise ValueError(f"unexpected target interval at checkpoint {n}")
    if db.execute("SELECT 1 FROM balance WHERE count<>0 LIMIT 1").fetchone():
        raise ValueError(f"missing target interval at checkpoint {n}")
    return n


def target_time(target, tables, source_time):
    cutoff = stamp(source_time)
    selected = None
    for target_at, source_at in checkpoints(target, timeline(tables)):
        if source_at <= cutoff:
            selected = datetime.fromisoformat(target_at)
    return selected


def present_tables(target, tables, clock):
    names = {tuple(("public." + name if "." not in name else name).split(".")): name for name in tables}
    query = "SELECT table_schema, table_name FROM information_schema.tables"
    with target.cursor() as cursor, closing(cursor.stream(query)) as records:
        existing = {key for key in records if key in names or key == ("public", clock)}
    return [names[key] for key in existing if key in names], ("public", clock) in existing


def verify(db, target, tables, clock, has_clock, *, complete):
    # A connection can hold only one active pgwire stream. Consume markers before reading documents.
    with closing(checkpoints(target, clock)) as ticks, closing(read(target, tables)) as actual:
        return verify_prefix(db, actual, ticks if has_clock else (), complete=complete)


def migrate(source, target, tables, verify_only, *, resume=False):
    if resume and verify_only:
        raise ValueError("choose either resume or verification")
    with closing(sqlite3.connect("")) as db:
        replay(db, source, target, tables, verify_only, resume)


def replay(db, source, target, tables, verify_only, resume):
    clock = timeline(tables)
    with source.transaction():
        source.execute("SET TRANSACTION READ ONLY")
        with closing(read(source, tables)) as rows:
            populated = replay_plan(db, rows, target)
    present, has_clock = present_tables(target, tables, clock)
    offset = 0
    if not verify_only:
        if resume:
            offset = verify(db, target, present, clock, has_clock, complete=False)
        else:
            with closing(read(target, present)) as actual:
                if has_clock or any(actual):
                    raise ValueError("target tables and import timeline must be empty")
        marker = sql.SQL("INSERT INTO {} (_id, source_time) VALUES ({}, {})")
        for index, tick in enumerate(source_ticks(db, offset), start=offset):
            target.execute("BEGIN READ WRITE")
            try:
                target.execute(marker.format(identifier(clock), sql.Literal(index), instant(datetime.fromisoformat(tick))))
                for statement, in db.execute("SELECT statement FROM events WHERE tick=? ORDER BY phase, rowid",
                                             (tick,)):
                    target.execute(statement)
                target.execute("COMMIT")
            except Exception:
                target.execute("ROLLBACK")
                raise
    verify(db, target, sorted(populated.union(present)), clock, has_clock or bool(populated), complete=True)
    count, = db.execute("SELECT COUNT(*) FROM history").fetchone()
    print(f"Verified {count} intervals across {len(tables)} tables")
    if populated:
        print(f"Source timestamps are mapped to writer-assigned system times in public.{clock}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--verify-only", action="store_true")
    mode.add_argument("--resume", action="store_true", help="verify the committed prefix before continuing")
    mode.add_argument("--as-of", type=datetime.fromisoformat, help="translate a zoned source time on a verified target")
    parser.add_argument("tables", nargs="+")
    args = parser.parse_args()
    if len(set(args.tables)) != len(args.tables):
        parser.error("duplicate table")
    with psycopg.connect(os.environ["RTDB_TARGET"], autocommit=True, prepare_threshold=None) as target:
        if args.as_of is not None:
            result = target_time(target, args.tables, args.as_of)
            print(result.isoformat() if result else "NULL")
        else:
            with psycopg.connect(os.environ["XTDB_SOURCE"], autocommit=True, prepare_threshold=None) as source:
                migrate(source, target, args.tables, args.verify_only, resume=args.resume)
