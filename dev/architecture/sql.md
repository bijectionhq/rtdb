# SQL

The [SQL specification](../../spec/sql.allium) covers statement settings, scalar expressions, casts, result types and window functions.

`rtdb-sql-syntax` owns the SQL grammar, and `rtdb-sql` binds it to `rtdb-plan` using the language contracts in `rtdb-lang`.
`rtdb-eval` evaluates bound expressions, and `rtdb-query-operators` supplies the execution operators.
The [read subsystem](read.md) admits the catalog, snapshot and visibility used by a statement.
