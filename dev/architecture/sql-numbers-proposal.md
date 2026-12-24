# Decision: SQL numbers and casts

**The owner approved all nine rows as recommended on 2026-12-23. They are built, and nothing was compiled or run (`VERIFY-DEBT.md`).**
They change SQL alone. XTQL and the typed API answer as before, except that an Arrow input with a bad decimal is refused for an XTQL query, too (row 9).
Each SQL rule has its own name in the code (`CastTarget::Sql…`, `RealAsDouble`, `bytes_like`), so no shared rule changed under XTQL.
Rows 10 to 12 came up while these were built. They follow the recommendation of this page, and the owner can still say no to each.

"Before" is what the code did when the page was written. It was read and not run.
"PostgreSQL" is from its documented rules and was not run either.

## What was decided

| # | Question | Before | PostgreSQL | Decided | Commit |
|---|---|---|---|---|---|
| 1 | `INTEGER` with `REAL` in `+ - * / %` | `REAL`: computed as a `DOUBLE`, then rounded | `DOUBLE` | `DOUBLE`, as `BIGINT` with `REAL` gives already | `fd3097bf05` |
| 2 | A `DOUBLE`, `DECIMAL` or text past the range of `REAL`, cast to `REAL` | infinity, or zero where it is too small | refused | refuse | `aa707a32fd` |
| 3 | `TIMESTAMP(n)`, `TIME(n)` and `DURATION(n)` of a value that is not text | `n` is dropped, also where it is not a legal precision | the value is rounded to `n` digits | apply `n` to every source, and refuse an illegal one | `52bec4789d` |
| 4 | `REAL` or `DOUBLE` cast to an integer type | the fraction is cut off: `2.7` gives `2` | rounded, half to even: `3` | round, half to even | `5b2805bbd3` |
| 5 | `DECIMAL` cast to an integer type | the fraction is cut off | rounded, half away from zero | round, half away from zero, together with 4 | `c4b2c5a717` |
| 6 | `SUM` over a column that holds both `DECIMAL` and an integer | refused with `rtdb.query/decimal-sum-input` | `NUMERIC` | sum exactly, as a `DECIMAL` with every digit of both types | `bba9255244` |
| 7 | `LIKE` over `BINARY` | wildcards are replaced in the hexadecimal text | wildcards are bytes | match bytes | `79a793408d` |
| 8 | `-x` and `ABS(x)` of an unsigned integer | a `DOUBLE`, rounded past 2^53 | has no unsigned types | `ABS` returns `x`; `-x` is the exact `BIGINT`, or an overflow | none needed, see below |
| 9 | An Arrow `DECIMAL(p, s)` input whose value has more than `p` digits | accepted; an expression that computes with it can be refused later | refused at input | refuse at input | `480d5c1eac` |

## What each one changes

"Stored" is a value that a statement computed and wrote.
No recommendation rewrites a stored row: a row keeps its value until a statement computes it again.

| # | Stored values | Comparisons, keys and types | Harm of waiting |
|---|---|---|---|
| 1 | a column filled from such an expression gets a `DOUBLE` where it got a `REAL` | the described result type changes, so a client that binds a 4-byte column must change; a comparison of an `INTEGER` with a `REAL` is exact already and stays | wrong digits: `16777217::INTEGER + 0::REAL` is `16777216` |
| 2 | no new infinity or false zero is stored; the ones that are there stay | none | a value turns into infinity without an error |
| 3 | new values have fewer digits | an equality or a key over `ts::TIMESTAMP(3)` can match more rows than before | `n` is written and has no effect |
| 4, 5 | a derived integer can differ by one | a key or a group computed from such a cast can name another row | the answers differ from PostgreSQL without an error |
| 6 | none: the statement was refused | none | `SUM(CASE WHEN paid THEN price ELSE 0 END)` over a `DECIMAL` price is refused; `ELSE 0::DECIMAL(10, 2)` avoids it |
| 7 | none | a predicate selects other rows | `X'1003' LIKE X'1253'` is true, because `25` in the middle of `1253` reads as `%`; one `_` stands for half a byte |
| 8 | a column can get an integer where it got a `DOUBLE` | the result type changes | wrong digits past 2^53 |
| 9 | such a value is no longer stored; the ones that are there stay readable | none | the refusal comes far from the statement that wrote the value |

## The choices that were not plain

* **3, cutting off and not rounding.** PostgreSQL rounds. RTDB cuts every source off at `n` digits, as it did for a text: a rounded instant can lie after the one it came from, and a period that ends there would hold it. An instant goes to the last such tick that is not after it, and a duration goes toward zero.
* **4 and 5.** The range is judged after the rounding. A job that derives `_id` from such a cast can address another row after the upgrade.
* **6.** The common type is found for the input of `SUM` alone. `CASE` and `COALESCE` keep the type of each value, because another type would change answers that exist.
* **7.** XTQL shares the text matcher. It keeps the hexadecimal rule for `BINARY`, and SQL has its own matcher.
* **8, this page was wrong.** It said that `-x` and `ABS(x)` of an unsigned integer give a `DOUBLE`. The arithmetic function does that, but no SQL value reaches it: a scan and a parameter read an unsigned integer as the signed integer of its width first. So the results were exact integers already. A test and a line in the spec pin it.

## How it is released

1. All rows land in one release, under one heading of `rust/release/CHANGELOG.adoc` that lists old and new answers and the columns to compute again.
2. No stored row is rewritten: nothing that is stored holds an expression. A row keeps its value until a statement computes it again, so `WHERE n = x::INTEGER` can miss a row that an earlier build filled.
3. During the rolling upgrade a statement gets the answer of the build that runs it, so nobody compares results before it ends. The slices of one Flight SQL statement are planned by the node that reads each slice, so two slices can follow two rules.
4. Rows 2, 3 and 9 add refusals: a write that one build accepts is refused by the next, and a retry after an unknown outcome must read the row first.

## Rows 10 to 12, open to a veto

| # | Question | Before | PostgreSQL | Decided | Commit |
|---|---|---|---|---|---|
| 10 | `DECIMAL` or text cast to a `DECIMAL` with fewer places | half to the even digit: `2.5` gave `3` as a `BIGINT` and `2` as a `DECIMAL(1, 0)` | half away from zero | half away from zero, as row 5 | `433858c6e3` |
| 11 | An unsigned integer above the largest signed one of its width, in a parameter of any language, a bulk ingest or an Arrow `COPY` | accepted and read as a negative number: a `UINT64` of 2^64 - 1 was stored as `-1` | has no unsigned types; refuses a number outside the type | refused, and the column and the value are named. Rows and native writes stay as they are. Parameters of XTQL follow since 2026-12-24 | `0c1fbc7d59` |
| 12 | The declared type of `SUM` over `DECIMAL(p, s)` | `DECIMAL(p, s)`, although the sum can have more digits: `COALESCE(SUM(v), 0)` was then refused, and row 9 refuses such a result that a client sends back | `NUMERIC` | as many digits as the width holds: 38 at 128 bits, 76 at 256 bits | `efb1c991c5` |
