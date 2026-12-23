# Proposal: the open questions on SQL numbers and casts

**This is a proposal. None of it is built.**
Each question below asks whether an SQL answer changes.
They are collected here so that the owner decides them once and one release carries them all: a client then checks its queries once.

"Today" is read from the code and was not run.
"PostgreSQL" is from its documented rules and was not run either.

## What to decide

| # | Question | Today | PostgreSQL | Recommendation |
|---|---|---|---|---|
| 1 | `INTEGER` with `REAL` in `+ - * / %` | `REAL`: computed as a `DOUBLE`, then rounded | `DOUBLE` | `DOUBLE`, as `BIGINT` with `REAL` gives already |
| 2 | A `DOUBLE`, `DECIMAL` or text past the range of `REAL`, cast to `REAL` | infinity, or zero where it is too small | refused | refuse |
| 3 | `TIMESTAMP(n)`, `TIME(n)` and `DURATION(n)` of a value that is not text | `n` is dropped, also where it is not a legal precision | the value is rounded to `n` digits | apply `n` to every source, and refuse an illegal one |
| 4 | `REAL` or `DOUBLE` cast to an integer type | the fraction is cut off: `2.7` gives `2` | rounded, half to even: `3` | round, half to even |
| 5 | `DECIMAL` cast to an integer type | the fraction is cut off | rounded, half away from zero | round, half away from zero, together with 4 |
| 6 | `SUM` over a column that holds both `DECIMAL` and an integer | refused with `rtdb.query/decimal-sum-input` | `NUMERIC` | sum exactly, as a `DECIMAL` with every digit of both types |
| 7 | `LIKE` over `BINARY` | wildcards are replaced in the hexadecimal text | wildcards are bytes | match bytes |
| 8 | `-x` and `ABS(x)` of an unsigned integer | a `DOUBLE`, rounded past 2^53 | has no unsigned types | `ABS` returns `x`; `-x` is the exact `BIGINT`, or an overflow |
| 9 | An Arrow `DECIMAL(p, s)` input whose value has more than `p` digits | accepted; an expression that computes with it can be refused later | refused at input | refuse at input |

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

## Where the choice is not plain

* **3, rounding or cutting off.** RTDB cuts text off at `n` digits today, and `spec/sql.allium` says so. PostgreSQL rounds.
  The recommendation keeps cutting off, for every source alike: a rounded instant can lie after the one it came from, and a period that ends there would hold it. XTQL keeps its own rule, which its tests pin.
* **4 and 5, the largest change.** `spec/sql.allium` pins the cut for `DECIMAL`. For `REAL` and `DOUBLE` it says nothing.
  A job that derives `_id` from such a cast can address another row after the upgrade.
  If only one of the nine is refused, it is this one: then write the cut for `REAL` and `DOUBLE` into the spec, too.
* **7, a rule taken from the reference.** `spec/sql.allium` states today's rule and `rust/crates/sql/tests/like_calls.rs` pins it.
  XTQL shares the matcher, so the decision must say whether XTQL changes with SQL.
* **8, a related question.** SQL reads a stored unsigned column as the signed integer of its width, so an unsigned 64-bit value past the largest `BIGINT` reads as negative.
  That is a rule about stored data and is not decided here. A refusal at the write would be the smallest step.

## How to release it

1. The owner marks each row: recommended, today's rule stays, or another rule.
2. One commit for each accepted row changes the code, its line in `spec/sql.allium` and a regression test with the example of this page. A row that keeps today's rule gets its line in the spec, too.
3. All land in one release, under one heading of `rust/release/CHANGELOG.adoc` that lists old and new answers and the columns to compute again.
4. During the rolling upgrade a statement gets the answer of the build that runs it, so nobody compares results before it ends.
   Rows 2, 3, 8 and 9 add refusals: a write that one build accepts is refused by the next, and a retry after an unknown outcome must read the row first.
