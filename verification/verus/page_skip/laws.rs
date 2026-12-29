// What a scan relies on when it passes over a page because of the query's own predicate.
use crate::page_skip::*;
use vstd::prelude::*;

verus! {

/// What the tests of columns mean for a row.
#[verifier::reject_recursive_types(T)]
#[verifier::reject_recursive_types(R)]
pub ghost struct Meaning<T, R> {
    /// The row satisfies the comparison.
    pub accepts: spec_fn(T, R) -> bool,
    /// The row has what the test looks for in its column: a value other than null, or for a test of a missing value none.
    pub valued: spec_fn(T, R) -> bool,
}

/// Which column tests the row satisfies.
pub open spec fn accepts_of<T, R>(meaning: Meaning<T, R>, row: R) -> spec_fn(T) -> bool {
    |column: T| (meaning.accepts)(column, row)
}

/// The row satisfies the whole predicate.
pub open spec fn satisfies<T, R>(test: SkipTest<T>, meaning: Meaning<T, R>, row: R) -> bool {
    holds(test, accepts_of(meaning, row))
}

/// A test that the summary refutes does not hold where each refuted column test fails.
proof fn a_refuted_test_fails<T, C, E, S: Fn(&T) -> Seen<C>, M: Fn(&T, C) -> Result<bool, E>>(
    test: SkipTest<T>, sees: S, meets: M, accepts: spec_fn(T) -> bool,
)
    requires
        refuted(test, sees, meets),
        forall|column: T| #[trigger] column_refuted(column, sees, meets) ==> !accepts(column),
    ensures !holds(test, accepts),
    decreases test,
{
    reveal(refuted);
    reveal(holds);
    match test {
        SkipTest::All(tests) => {
            let i = choose|i: int| 0 <= i < tests@.len() && refuted(#[trigger] tests@[i], sees, meets);
            a_refuted_test_fails(tests@[i], sees, meets, accepts);
            assert(!holds(tests@[i], accepts));
        },
        SkipTest::Any(tests) => {
            assert forall|i: int| 0 <= i < tests@.len() implies !holds(#[trigger] tests@[i], accepts) by {
                assert(refuted(tests@[i], sees, meets));
                a_refuted_test_fails(tests@[i], sees, meets, accepts);
            }
        },
        SkipTest::Column(column) => { assert(column_refuted(column, sees, meets)); },
        _ => {},
    }
}

/// A conjunction, a disjunction and a membership keep the rows that the predicate accepts, as built from the tests of their
/// parts: a part that no summary speaks of may hold, and an absent item of a membership accepts nothing.
fn a_built_test_keeps_its_rows<T, R>(parts: Vec<SkipTest<T>>, meaning: Ghost<Meaning<T, R>>, row: Ghost<R>, every: bool)
    -> (out: SkipTest<T>)
    ensures
        every ==> satisfies(out, meaning@, row@)
            == (forall|i: int| 0 <= i < parts@.len() ==> #[trigger] satisfies(parts@[i], meaning@, row@)),
        !every ==> satisfies(out, meaning@, row@)
            == (exists|i: int| 0 <= i < parts@.len() && #[trigger] satisfies(parts@[i], meaning@, row@)),
{
    let ghost given = parts@;
    let ghost accepts = accepts_of(meaning@, row@);
    let out = if every { all(parts) } else { any(parts) };
    proof {
        assert(satisfies(out, meaning@, row@) == holds(out, accepts));
        assert forall|i: int| 0 <= i < given.len()
            implies #[trigger] satisfies(given[i], meaning@, row@) == holds(given[i], accepts) by {}
        if every {
            if each_holds(given, accepts) {
                assert forall|i: int| 0 <= i < given.len() implies #[trigger] satisfies(given[i], meaning@, row@) by {
                    assert(holds(given[i], accepts));
                }
            } else {
                let i = choose|i: int| 0 <= i < given.len() && !#[trigger] holds(given[i], accepts);
                assert(!satisfies(given[i], meaning@, row@));
            }
        } else if some_holds(given, accepts) {
            let i = choose|i: int| 0 <= i < given.len() && #[trigger] holds(given[i], accepts);
            assert(satisfies(given[i], meaning@, row@));
        } else {
            assert forall|i: int| 0 <= i < given.len() implies !#[trigger] satisfies(given[i], meaning@, row@) by {
                assert(!holds(given[i], accepts));
            }
        }
    }
    out
}

/// The rows that have a value in a column.
#[verifier::opaque]
pub open spec fn values(rows: Seq<bool>) -> int
    decreases rows.len(),
{
    if rows.len() == 0 { 0 } else { values(rows.drop_last()) + if rows.last() { 1int } else { 0 } }
}

proof fn as_many_values_as_rows_leave_none_out(rows: Seq<bool>)
    ensures
        0 <= values(rows) <= rows.len(),
        values(rows) == rows.len() ==> forall|i: int| 0 <= i < rows.len() ==> #[trigger] rows[i],
    decreases rows.len(),
{
    reveal(values);
    if rows.len() > 0 {
        let rest = rows.drop_last();
        as_many_values_as_rows_leave_none_out(rest);
        if values(rows) == rows.len() {
            assert forall|i: int| 0 <= i < rows.len() implies #[trigger] rows[i] by { if i < rest.len() { assert(rest[i]); } }
        }
    }
}

/// A page whose counts are those of its rows is skipped for a missing value only where no row lacks one.
pub fn a_page_without_a_missing_value(rows: Option<i64>, count: Option<i64>, page: Ghost<Seq<bool>>) -> (out: bool)
    requires
        rows matches Some(rows) ==> rows as int == page@.len() as int,
        count matches Some(count) ==> count as int == values(page@),
    ensures out ==> forall|i: int| 0 <= i < page@.len() ==> #[trigger] page@[i],
{
    proof { as_many_values_as_rows_leave_none_out(page@); }
    holds_every_row(rows, count)
}

/// A page that a scan skips because of the query's own predicate has no row that satisfies it.
///
/// The page answers for its summary: a column without a summary, or with an empty one, is null in every row, a test of a
/// missing value says so only by `a_page_without_a_missing_value`, and where the
/// tested kind is refuted and nothing lies beside it, no row satisfies the comparison. A comparison with null is not
/// satisfied. For bytes the last is `key_bound::an_accepted_value_keeps_its_page` over `a_page_encloses_its_keys`, and for
/// numbers and times it is the premise DOUBLE-SCALE at `PageTest::numeric`.
pub fn a_skipped_page_has_no_match<T, C, E, R, S, M>(
    test: &SkipTest<T>, sees: S, meets: M, meaning: Ghost<Meaning<T, R>>, rows: Ghost<Seq<R>>,
) -> (out: Result<bool, E>)
    where S: Fn(&T) -> Seen<C> + Copy, M: Fn(&T, C) -> Result<bool, E> + Copy,
    requires
        forall|column: &T| #[trigger] call_requires(sees, (column,)),
        forall|column: &T, summary: C| #[trigger] call_requires(meets, (column, summary)),
        forall|column: T, row: R| #[trigger] (meaning@.accepts)(column, row) ==> (meaning@.valued)(column, row),
        forall|column: T, seen: Seen<C>, i: int| #[trigger] call_ensures(sees, (&column,), seen) && seen.summarized
            && (seen.column is None || seen.empty) && 0 <= i < rows@.len()
            ==> !(meaning@.valued)(column, #[trigger] rows@[i]),
        forall|column: T, seen: Seen<C>, i: int| #[trigger] call_ensures(sees, (&column,), seen) && seen.summarized
            && seen.column is Some && !seen.beside
            && call_ensures(meets, (&column, seen.column->0), Ok::<bool, E>(false)) && 0 <= i < rows@.len()
            ==> !(meaning@.accepts)(column, #[trigger] rows@[i]),
    ensures
        out matches Ok(may) ==> (!may ==> forall|i: int| 0 <= i < rows@.len()
            ==> !satisfies(*test, meaning@, #[trigger] rows@[i])),
{
    let out = may_match(test, sees, meets);
    proof {
        if out matches Ok(may) && !may {
            assert forall|i: int| 0 <= i < rows@.len() implies !satisfies(*test, meaning@, #[trigger] rows@[i]) by {
                let row = rows@[i];
                assert forall|column: T| #[trigger] column_refuted(column, sees, meets)
                    implies !(meaning@.accepts)(column, row) by {
                    let seen = choose|seen: Seen<C>| #[trigger] call_ensures(sees, (&column,), seen) && seen.summarized
                        && (seen.column is None || seen.empty
                            || (!seen.beside && call_ensures(meets, (&column, seen.column->0), Ok::<bool, E>(false))));
                    if seen.column is None || seen.empty {
                        assert(!(meaning@.valued)(column, rows@[i]));
                    } else {
                        assert(!(meaning@.accepts)(column, rows@[i]));
                    }
                }
                assert forall|column: T| #[trigger] column_refuted(column, sees, meets)
                    implies !accepts_of(meaning@, row)(column) by {}
                a_refuted_test_fails(*test, sees, meets, accepts_of(meaning@, row));
            }
        }
    }
    out
}

/// A row that has one of the looked-for values satisfies the test of them all, so a page that is skipped by that test holds no
/// such row (`a_skipped_page_has_no_match`). `made` accepts the row by the test of its own value. A label that is absent or
/// that nobody may read by is no such value, and its row alone keeps no page.
fn a_row_with_a_wanted_value_satisfies_the_membership<V, T, R, F: Fn(&V) -> Option<T>>(
    values: &[V], made: F, meaning: Ghost<Meaning<T, R>>, row: Ghost<R>,
) -> (out: SkipTest<T>)
    requires forall|value: &V| #[trigger] call_requires(made, (value,)),
    ensures
        (exists|i: int| 0 <= i < values@.len() && wanted(#[trigger] values@[i], made, accepts_of(meaning@, row@)))
            ==> satisfies(out, meaning@, row@),
{
    let ghost accepts = accepts_of(meaning@, row@);
    let out = one_of(values, made);
    proof {
        if exists|i: int| 0 <= i < values@.len() && wanted(#[trigger] values@[i], made, accepts) {
            let i = choose|i: int| 0 <= i < values@.len() && wanted(#[trigger] values@[i], made, accepts);
            assert(wanted(values@[i], made, accepts));
            assert(holds(out, accepts));
        }
    }
    out
}

}
