"""Compare read-only SQL over pgwire using connection strings supplied through the environment."""
import argparse
import json
from collections import Counter
from contextlib import ExitStack
from itertools import product

import psycopg

from temporal_compare import connect


def cases():
    for a, b in product(("NULL", "TRUE", "FALSE"), repeat=2):
        for op in ("AND", "OR", "=", "IS DISTINCT FROM", "IS NOT DISTINCT FROM"):
            yield "logic", f"SELECT {a} {op} {b}", None
    for a, b in product(("NULL", "-3", "0", "7"), repeat=2):
        for op in ("=", "<>", "<=", ">=", "<", ">", "+", "-", "*"):
            yield "integer", f"SELECT ({a}) {op} ({b})", None
        for fn in ("COALESCE", "NULLIF", "GREATEST", "LEAST"):
            yield "conditional", f"SELECT {fn}({a}, {b})", None
    for s in ("''", "'Aé'", "' a b '", "'🙂'", "'ab''cd'", "CAST(NULL AS VARCHAR)"):
        for expression in ("LOWER({})", "UPPER({})", "CHAR_LENGTH({})", "TRIM({})",
                           "SUBSTRING({} FROM 2 FOR 1)", "{} LIKE '%b%'", "{} || 'x'"):
            yield "text", "SELECT " + expression.format(s), None
    for day in ("1969-12-31", "2000-02-29", "2020-12-31", "2021-01-01", "2024-02-29"):
        for field in ("YEAR", "MONTH", "DAY", "DOW", "DOY"):
            yield "calendar", f"SELECT EXTRACT({field} FROM DATE '{day}')", None
    for fn in ("COUNT", "SUM", "MIN", "MAX", "AVG", "COUNT(DISTINCT"):
        call = f"{fn} n)" if "(" in fn else f"{fn}(n)"
        for where in ("", " WHERE n IS NULL", " WHERE n > 10", " WHERE n <= 0"):
            yield "aggregate", f"SELECT {call} FROM (VALUES (1), (1), (NULL), (-2)) AS t(n){where}", None
    for join in ("INNER", "LEFT", "RIGHT", "FULL OUTER"):
        for predicate in ("a.n = b.n", "a.n IS NOT DISTINCT FROM b.n", "a.n < b.n"):
            yield "join", (f"SELECT a.i, b.j FROM (VALUES (1, 1), (2, NULL), (3, 2)) AS a(i,n) "
                           f"{join} JOIN (VALUES (4, 2), (5, NULL), (6, 2)) AS b(j,n) ON {predicate} "
                           "ORDER BY a.i NULLS LAST, b.j NULLS LAST"), None
    for op in ("UNION", "UNION ALL", "EXCEPT", "INTERSECT"):
        yield "set", (f"SELECT n FROM (VALUES (1), (2), (NULL)) AS t(n) {op} "
                      "SELECT n FROM (VALUES (2), (3), (NULL)) AS u(n) ORDER BY n NULLS LAST"), None
    for expr in ("ROW_NUMBER()", "RANK()", "DENSE_RANK()", "SUM(n)", "COUNT(*)"):
        for partition in ("", "PARTITION BY k "):
            yield "window", (f"SELECT i, {expr} OVER ({partition}ORDER BY n, i) AS w "
                             "FROM (VALUES (1, 1, 9), (2, 2, 3), (3, 1, 4)) AS t(i,k,n) ORDER BY i"), None
    for mode in ("binding", "prepared", "binary"):
        for value in (0, -3, 65536, 2**40, 2**63 - 1):
            yield mode, "SELECT CAST(%s AS BIGINT)", (value,)
        for value in ("", "café", "a'b", "🙂", None):
            yield mode, "SELECT CAST(%s AS VARCHAR)", (value,)


def typed(value):
    if isinstance(value, dict):
        return ["object", sorted((k, typed(v)) for k, v in value.items())]
    if isinstance(value, (list, tuple)):
        return [type(value).__name__, [typed(v) for v in value]]
    return [type(value).__name__, str(value)]


def run(conn, mode, query, params):
    try:
        cursor = conn.execute(query, params, prepare=mode == "prepared", binary=mode == "binary")
        return {"rows": typed(cursor.fetchall())}
    except psycopg.Error as error:
        if conn.closed:
            raise
        return {"error": error.sqlstate, "message": error.diag.message_primary}


def compare(connections):
    totals = Counter()
    failures = []
    reasons = Counter()
    for mode, query, params in cases():
        totals[mode] += 1
        results = {name: run(conn, mode, query, params) for name, conn in connections.items()}
        reference = next(iter(results.values()))
        if "error" in reference or any(result != reference for result in results.values()):
            errors = sum("error" in result for result in results.values())
            if errors == len(results):
                reason = "all_error"
            elif "error" in reference:
                reason = "reference_error"
            elif errors:
                reason = "target_error"
            else:
                reason = "result_difference"
            reasons[reason] += 1
            failures.append(dict(group=mode, reason=reason, sql=query, parameters=params, results=results))
    return dict(counts=dict(totals), total=sum(totals.values()), reasons=dict(reasons), failures=failures)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("env", nargs="+", help="distinct environment variable names for the servers")
    args = parser.parse_args()
    if len(set(args.env)) != len(args.env) or len(args.env) < 2:
        parser.error("provide at least two distinct environment variables")
    with ExitStack() as stack:
        report = compare({name: stack.enter_context(connect(name)) for name in args.env})
    print(json.dumps(report, ensure_ascii=False))
    return int(bool(report["failures"]))


if __name__ == "__main__":
    raise SystemExit(main())
