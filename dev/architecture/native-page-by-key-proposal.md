# Proposal: native query pages that continue by key

**This is a proposal. None of it is built.** It was written on 2026-12-23 from the source.
Costs are counted from the source and not measured.

## What happens today

Each page runs the whole statement again at the same basis, sorts all rows, skips `offset` rows and digests the rows it skips.
The digest refuses a page when the rows before it are not the rows that were sent.
The work of all pages together grows with the square of their number.
An exact replica refuses such a chain through its CPU allowance, and a primary refuses nothing.

## What a key saves, and what it does not

A page that continues by key replaces the skip and the digest with a cut: only rows after the last sent row are kept.
**The cut alone does not remove the square.**
Rows lie in the order of a keyed hash of `_id`, so no scan is ordered by a value, and each page still scans the table.
The cut saves the full sort, because a page needs only its first `n` rows, and it saves the digest.
An ordered index does not help yet, because the claim for a whole order reads every entry of the index for each page.
The square goes away only when the cut also bounds the index read.

## When an order is total

An order is total when its sort expressions contain a unique key of the output as plain columns, not inside a function.
The plan has no notion of a unique key today, so it must derive one.

| Plan node | Unique key |
| --- | --- |
| Scan at one valid time and one system time, placed at home or by `_id` | `_id` |
| The same scan, placed by another column | `_id` and that column |
| Scan over all valid time | the key above and `_valid_from` |
| Scan over system time | none |
| Filter, sort, limit | the key of the input |
| Project, extend, rename | the key of the input, if all its columns stay |
| Aggregate | the group columns |
| Distinct | all columns |
| Join, outer joins included | the keys of both sides together, where all nulls count as equal |
| Semi join, anti join | the key of the left side |
| Values, unnest, `UNION ALL` and every other node | none |

Where no key is found, the order counts as not total, and the page takes today's way with the digest.

## How the cut compares

- The cut uses the comparator of the sort, never SQL `>`, because a comparison with null is unknown and drops the row.
- **Null:** all nulls are equal, and each sort column has its own `NULLS FIRST` or `NULLS LAST`.
- **Floats:** the sort keeps -0.0 and +0.0 apart, `OrderKey` does not, and all NaN are equal.
  A cut through `OrderKey` could skip or repeat rows at zero.
  A float is never the tie-breaker, because an `_id` is not a float.
- **Collation:** text sorts by its bytes, so there is no collation to pin.
- **Time zone:** a date compared with a timestamp depends on the zone, so the token must name the zone of the first page.

## The token, the cut and the rights

- The token already names the basis, the clock and the erasure digest, so all pages read the same cut.
- The token has a fixed width today, and sort values and ids have no such bound.
  A token above 4 KiB is not made, and that chain takes today's way.
- The token carries values of rows, so it stays sealed.
- An older node refuses the longer token as an expired cursor, so during a rolling upgrade a client must start its query again.
- Each page is admitted again, so a right that was withdrawn refuses the next page.
  A reader who sees only some rows cannot page at all today, and that stays.
  An erase between two pages refuses the next page, and that stays.

## Decision asked for

**Do not build it now.** It is not additive.
It needs unique keys in the plan, an operator that seeks with the comparator of the sort, a range in the ordered claim, and a new token format.

The step to take first is in `sql-indexes` and changes no format.
When the leading column of an order also has a range predicate, `OrderedClaimProvider::propose` gives the ordered claim that predicate instead of `FullOrder`.
The ordered reader already narrows by such a payload.
A client that writes `WHERE k > $1 ORDER BY k LIMIT n` with a unique `k`, at an exact basis, then pays only for the rest of the index on each page.

Until then a client that wants the whole answer asks without a page: the answer is one stream and costs one run.
