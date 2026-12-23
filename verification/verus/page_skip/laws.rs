// What a scan relies on when it passes over a page because of the query's own predicate.
use crate::page_skip::*;
use vstd::prelude::*;

verus! {

/// What the tests of columns mean for a row.
pub ghost struct Meaning<T, R> {
    /// The row satisfies the comparison.
    pub accepts: spec_fn(T, R) -> bool,
    /// The row has a value other than null in the compared column.
    pub valued: spec_fn(T, R) -> bool,
}

/// The row satisfies the whole predicate.
pub open spec fn satisfies<T, R>(test: SkipTest<T>, meaning: Meaning<T, R>, row: R) -> bool
    decreases test,
{
    match test {
        SkipTest::Always => true,
        SkipTest::Never => false,
        SkipTest::All(tests) => forall|i: int| 0 <= i < tests.len() ==> #[trigger] satisfies(tests[i], meaning, row),
        SkipTest::Any(tests) => exists|i: int| 0 <= i < tests.len() && #[trigger] satisfies(tests[i], meaning, row),
        SkipTest::Column(column) => (meaning.accepts)(column, row),
    }
}

/// A test that the summary refutes is satisfied by no row for which each refuted column test fails.
proof fn a_refuted_test_fails<T, C, E, R, S: Fn(&T) -> Seen<C>, M: Fn(&T, C) -> Result<bool, E>>(
    test: SkipTest<T>, sees: S, meets: M, meaning: Meaning<T, R>, row: R,
)
    requires
        refuted(test, sees, meets),
        forall|column: T| #[trigger] column_refuted(column, sees, meets) ==> !(meaning.accepts)(column, row),
    ensures !satisfies(test, meaning, row),
    decreases test,
{
    match test {
        SkipTest::All(tests) => {
            let i = choose|i: int| 0 <= i < tests.len() && #[trigger] refuted(tests[i], sees, meets);
            a_refuted_test_fails(tests[i], sees, meets, meaning, row);
            assert(!satisfies(tests[i], meaning, row));
        },
        SkipTest::Any(tests) => {
            assert forall|i: int| 0 <= i < tests.len() implies !#[trigger] satisfies(tests[i], meaning, row) by {
                assert(refuted(tests[i], sees, meets));
                a_refuted_test_fails(tests[i], sees, meets, meaning, row);
            }
        },
        SkipTest::Column(column) => { assert(column_refuted(column, sees, meets)); },
        _ => {},
    }
}

/// A page that a scan skips because of the query's own predicate has no row that satisfies it.
///
/// The page answers for its summary: a column without a summary, or with an empty one, is null in every row, and where the
/// tested kind is refuted and nothing lies beside it, no row satisfies the comparison. A comparison with null is not
/// satisfied.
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
        out matches Ok(may) && !may ==> forall|i: int| 0 <= i < rows@.len()
            ==> !satisfies(*test, meaning@, #[trigger] rows@[i]),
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
                a_refuted_test_fails(*test, sees, meets, meaning@, row);
            }
        }
    }
    out
}

}
