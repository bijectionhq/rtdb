# SQL

The [SQL specification](../../spec/sql.allium) covers statement settings, scalar expressions, casts, result types and window functions.

`rtdb-sql-syntax` owns the SQL grammar, and `rtdb-sql` binds it to `rtdb-plan` using the language contracts in `rtdb-lang`.
`rtdb-eval` evaluates bound expressions, and `rtdb_query::operators` supplies the execution operators.
The [read subsystem](read.md) admits the catalog, snapshot and visibility used by a statement.

## Rewrite laws

An operator or optimizer rule owes one local law: the two sides denote the same answer to an observer that sees row order, multiplicity or only membership.
Lean `RTDB.Query.Semantics` defines these three equalities (`Same`) and proves which operators carry each one upwards.
Lean `RTDB.Query.Plan` gives a whole plan its meaning.
A query without a total order has several answers, so a plan denotes the set of answers it allows (`Allows`).
`Rule` lists the rewrites with their conditions.
Rust `rtdb_plan::rules` holds one function for each, and only that module can construct a `Rewrite`, so the optimizer cannot make a rewrite that is not listed.
`optimize.rs` chooses which rules to try and where, and its join order is a search that `rules::joins_reordered` checks and does not trust.
Two rules cover a whole pass without one law: `without_unused_columns` and `decorrelated`.
In Lean, `the_executed_plan_answers_the_query` says that the rows of a sound physical plan are an allowed answer of the query, wherever and however often those rewrites were made.
`Physical.Sound` is what the planner and the executor owe: a scan that names every row the predicate can admit, and parts that keep matching rows together.
Lean `RTDB.Query.Exec` makes that meaning executable for a small language of nested queries: joins, `EXISTS`, `IN` and `NOT IN`, grouping, whole-input aggregates, set operations, `DISTINCT` and ordered pages over nullable integers.
`the_answer` proves that the answer it computes is the only one allowed, in its order where the query has one.
`lake exe rtdb-oracle --emit query_meaning` writes 400 generated queries with their SQL text and answers, and `rust/crates/sql/tests/meaning.rs` runs each through the parser, the planner and the executor: in whole pages, one row at a time, and spilled.
That test is what covers the Rust that no proof reads, so an operator that SQL gains belongs in `Exec` too.
Lean `RTDB.Query.Splits` states once when an operator may run part by part (`Divides`) and proves it for hash joins, `GROUP BY`, `DISTINCT` and the set operations.
Rust `hash_split::Split::deal` is the one step that hands rows to parts, for spilled joins, groupings and set operations, and Verus proves that it puts each row in the part of its hash and in no other.
Inner, left and full joins carry all three, the tested side of a semi, anti or mark join matters only through its members, and grouping needs the bag.
`INTERSECT ALL` keeps the smaller number of copies and `EXCEPT ALL` the difference (`count_intersectAll`, `count_exceptAll`), so both inputs matter as bags.
`BatchSet` keeps each left row by `join_sides::keeps_member`, the decision of a semi or an anti join (`intersectAll_step`, `exceptAll_step`).
Under `ALL` a search of its index takes the first equal row that no earlier search took (`take_once`), and a scan that searches this way is the set operation (`the_index_answers_intersectAll`, `the_index_answers_exceptAll`).
The row-at-a-time fold `Operators.groupBy` has the groups of the denotation `groups` (`groupBy_is_groups`).
`LIMIT` carries equality of sequences only (`slice_needs_order`), so a rule that reorders rows, such as a join reorder, is sound below a limit only under a sort by a total order (`IndexBounds.sort_same`).
A `WHERE` conjunct on one side of a join moves below it exactly when `join_push::pushes_into` says so (`where_left_moves_iff`, `where_right_moves_iff`).
An `ON` conjunct moves into a side exactly when `join_push::condition_pushes_into` says so (`on_left_moves_iff`, `on_right_moves_iff`): the join must not keep that side whole.
`rules.rs` asks both by join kind (`join_push::selection_moves`, `join_push::condition_moves`), and `Semantics.selection_on_left`, `selection_on_right`, `condition_on_left` and `condition_on_right` prove every move they allow.
`join_push::extends_side` says which side a join kind extends with NULL: the output columns of that side are nullable, and a hash join keeps the rows of the other one (`Semantics.hash_join_is_joined`, for either build side).
A probe row looks only at the build rows of its hash (`a_bucket_holds_the_matches`), and an index leads from a key to exactly its rows (Verus `row_chains`).
Pages and morsels cut the probe side without changing the answer (`pieces_are_the_join`), and a spilled join answers the same rows part by part (`spilled_parts_are_the_join`).
All of this needs keys that `=` accepts to have one hash.
A single-row join takes no conjunct, because its build must not evaluate rows past the second match.
`RTDB.Query.IndexBounds` proves that a covering index scan, rechecked and then cut, is the ordered page, and that the early stop of `bound_cutoff::precedes` keeps every row of the page.
The keys of each family lie in SQL order (Verus `sql_key_order`), except that they hold the two zeros apart, so a zero or a NaN bounds no range (`float_bits::bounds_a_range`).
A comparison's key range answers it exactly for a present bound of the column's family (`range_exact`), and a scan of exact ranges is cut without a recheck (`range_page`).
Its contract `rangeHolds` and the Verus spec `index_key::comparison::admits` answer by one linked rule (`RangeComparison.answers`).
A typed seek intersects the comparisons of a column by the cuts `index_key::lower_cut` and `upper_cut` place (`window_exact`); Verus `seek_window` proves the window exact on the stored keys.
`RTDB.Query.Windows` proves that a window keeps every row, needs only the bag of its input under a total order, and lets a selection on its partition key move below it.
Any other selection may renumber the rows it keeps (`a_row_selection_renumbers`).
The positions that `window_target` computes inside the one sorted run read the same rows as that denotation (`lead_in_place`, `lag_in_place`).
Scalar evaluation is total in these laws, so failure, volatility and memory admission stay separate obligations of each rule.
`RTDB.Query.All` imports these modules, so a build of the `RTDB` library checks them.

## External tables

A host registers tables that another system keeps, such as the snapshots of Iceberg or Delta, in `NodeServices::external_tables`.
`rtdb-query` owns the registry `ExternalTables` and the traits `ExternalTableSource` and `ExternalPartition`, and `rtdb-session` exports them again.
RTDB has no reader of a lakehouse format: the host brings one that gives Arrow batches.

A table is registered for one database and is named `catalog.schema.table` there, so `catalog` stands where a database name stands.
A database of the read with the same name hides the catalog.
Its binding has the source `TableSource::External`, and `open_external_table` gives its batches to the same filters, joins, sorts and aggregates that stored rows meet.
A statement holds the registry as it was when the statement was admitted, so a table that is removed meanwhile is read to its end.
A cached plan binds again, so it does not outlive a table that was removed or has other columns.

The comparisons of a column with a literal or a parameter are offered to the source as `ExternalFilter`.
They are advice: the engine tests every predicate again, so a source that ignores them gives the same answer.
Each batch is checked against the schema that was registered and is charged to the memory of the statement before an operator sees it.
The source allocates the batch before that charge, so the charge does not bound what one batch of a source takes.

An external row lies outside every guarantee that RTDB gives for its own rows:

- It is read when the statement runs and at no cut. A snapshot token or an exact basis fixes the stored side alone, and a page that is asked again may differ. A source that has to repeat an answer registers a table over one fixed snapshot.
- It has no valid time, no system time and no system column. A temporal clause on it is refused, and a default of the statement does not reach it.
- No claim covers it, so a read-write transaction and a write see no external table. An erase does not reach it.
- It has no label, so a reader whose rows are restricted sees no external table.
- The planner knows no row count for it and splits it into no fragments. The partitions of a scan are read one after another.
- `information_schema` and `pg_catalog` do not list it.

## Ordered slices

`rtdb_plan::prepare` uses `fuse_bounds` to rebuild only a successful path to an unfetched sort.
`Relation::validate` binds column references to the child and restricts counts to literals or parameters.
The planner and `rtdb_query::open_columns` share `Expr::direct_column_id`, the test for positional `BatchProject` execution.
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
