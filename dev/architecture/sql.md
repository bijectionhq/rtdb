# SQL

The [SQL specification](../../spec/sql.allium) covers statement settings, scalar expressions, casts, result types and window functions.

`rtdb-sql-syntax` owns the SQL grammar, and `rtdb-sql` binds it to `rtdb-plan` using the language contracts in `rtdb-lang`.
`rtdb-eval` evaluates bound expressions, and `rtdb-query-operators` supplies the execution operators.
The [read subsystem](read.md) admits the catalog, snapshot and visibility used by a statement.

## Ordered slices

`rtdb_plan::prepare` uses `fuse_bounds` to rebuild only a successful path to an unfetched sort.
`Relation::validate` binds column references to the child and restricts counts to literals or parameters.
The planner and `rtdb_query::operators` share `Expr::direct_column_id`, the test for positional `BatchProject` execution.
For sorted keys 0 and 1, projecting 1/k before skipping one row must still encounter division by zero.
Copying k twice instead permits slicing first and retains both output positions.
Projection may discard the tie key only after ordering.

`RTDB.Query.SearchVisibility.posting_page` starts with the required slots of a captured read.
It compares the same resolved order, peer input and projection at every cursor position.
An unopened lazy suffix has no implied load obligation from this law.
The logical projected row count bounds neither scan work nor retained Arrow buffers.
Execution still charges the chosen operators and may refuse for budget or cancellation.

`select_at` and `fuse_bounds` require every retained expression to be positional, including extension aliases.
For input 0, 1, 1, selecting a copy equal to 1 after projecting 1/k must encounter the first error.
Replacing 1/k with a second copy permits selection at the source and still emits two occurrences.
`build_batches_at` uses the resolved positions from `operator_template` to stop join pruning and remaining-order propagation at scalar projections.
`projected_bound` removes IID provenance even for copies.
`sort_prefix_len` caps the requested input prefix after opening the child and evaluating both bounds in order.

`SearchVisibility.positional_selection_slice` substitutes a total predicate over the copied slots.
`grouped_posting_page` uses a resolved peer at the same cut, one active slot per occurrence and a complete comparator.
Grouping [1, 0] by slot visits 0 first, so a stable sort on a constant key cannot replace the original tie order.
A caller needing arrival order must retain original ordinals through the merge or avoid regrouping.
The law does not infer a peer's completeness from an empty response or grant access to unread slots.
