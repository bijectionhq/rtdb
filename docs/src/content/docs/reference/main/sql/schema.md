---
title: SQL Schema
---

XTDB's schema is largely inferred, but you may create tables ahead-of-time if required, to prevent table-not-found or column-not-found errors.

Normally this isn't required - you can simply `INSERT` data to get started.

## CREATE TABLE (v2.2+)

Tables can be created or altered with the `CREATE TABLE` statement.

```railroad
const createTable = rr.Sequence("CREATE", rr.Optional(rr.Sequence("OR", "ALTER"), "skip"), "TABLE", "<table name>")
const colNames = rr.Sequence("(", rr.OneOrMore("<column name>", ","), ")")
return rr.Diagram(rr.Sequence(createTable, rr.Optional(colNames, "skip")))
```

* Column names are optional and do not yet support a type declaration.
* `CREATE TABLE` does not fail if the table exists; any columns declared will be added to the existing table.

e.g.:

```sql
CREATE TABLE users (_id, name, email);
```

## CREATE VECTOR INDEX

A vector index lets a nearest-neighbour query opted in with `APPROXIMATE_NEAREST` read an approximate route over one vector column.

```sql
CREATE VECTOR INDEX [IF NOT EXISTS] <index name> ON <table name> (<column name>)
  WITH (dimensions = <n>, method = 'ivf', recall = <target>);

DROP VECTOR INDEX <index name>;
```

* `dimensions` is positive, `method` is `'ivf'`, and `recall` is in `(0, 1]`.
* `xt.vector_indexes` lists each index: its table, column, dimensions, method and recall.
* On an RTDB Multi deployment, a vector index cannot be partitioned: `PARTITION BY (<columns>)` fails with `rtdb.multi/vector-partition`.
