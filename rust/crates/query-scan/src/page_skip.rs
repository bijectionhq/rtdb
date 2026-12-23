//! Whether a scan may pass over a page because of the query's own predicate: the one decision, from what the page's
//! summary says of the columns that the predicate compares.
//!
//! A page is skipped only where no row on it satisfies the predicate. The law `a_skipped_page_has_no_match` in
//! `verification/verus/page_skip` says that over the rows themselves, for every test of a column, however tests are joined.
//! What a summary says of one kind of value is `rtdb_format::kind_summary`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A predicate as far as a page's summary can refute it. A part that no summary speaks of is `Always`.
pub enum SkipTest<T> {
    Always,
    Never,
    All(Vec<SkipTest<T>>),
    Any(Vec<SkipTest<T>>),
    Column(T),
}

/// What a page's summary says to the test of one column.
pub struct Seen<C> {
    /// The page has a summary. A page without one says nothing.
    pub summarized: bool,
    /// The summary of the column. Where a summarized page has none, each of its rows has null there.
    pub column: Option<C>,
    /// The column holds no value but null.
    pub empty: bool,
    /// The column may hold a value that the test accepts and that the summary of the tested kind does not cover.
    pub beside: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The summary refutes the test of `column`.
pub open spec fn column_refuted<T, C, E, S: Fn(&T) -> Seen<C>, M: Fn(&T, C) -> Result<bool, E>>(
    column: T, sees: S, meets: M,
) -> bool {
    exists|seen: Seen<C>| #[trigger] call_ensures(sees, (&column,), seen) && seen.summarized
        && (seen.column is None || seen.empty
            || (!seen.beside && call_ensures(meets, (&column, seen.column->0), Ok::<bool, E>(false))))
}

/// The summary refutes the whole test: one part of a conjunction, or every part of a disjunction.
pub open spec fn refuted<T, C, E, S: Fn(&T) -> Seen<C>, M: Fn(&T, C) -> Result<bool, E>>(
    test: SkipTest<T>, sees: S, meets: M,
) -> bool
    decreases test,
{
    match test {
        SkipTest::Always => false,
        SkipTest::Never => true,
        SkipTest::All(tests) => exists|i: int| 0 <= i < tests.len() && #[trigger] refuted(tests[i], sees, meets),
        SkipTest::Any(tests) => forall|i: int| 0 <= i < tests.len() ==> #[trigger] refuted(tests[i], sees, meets),
        SkipTest::Column(column) => column_refuted(column, sees, meets),
    }
}

}

/// Whether the page may hold a row that satisfies `test`. `sees` reads the page's summary for the test of a column, and
/// `meets` asks whether the values that the column's summary covers may satisfy it. `meets` is asked only where the answer
/// matters.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall|column: &T| #[trigger] call_requires(sees, (column,)),
        forall|column: &T, summary: C| #[trigger] call_requires(meets, (column, summary)),
    ensures out matches Ok(may) && !may ==> refuted(*test, sees, meets),
    decreases *test,
))]
pub fn may_match<T, C, E, S, M>(test: &SkipTest<T>, sees: S, meets: M) -> Result<bool, E>
where
    S: Fn(&T) -> Seen<C> + Copy,
    M: Fn(&T, C) -> Result<bool, E> + Copy,
{
    match test {
        SkipTest::Always => Ok(true),
        SkipTest::Never => Ok(false),
        SkipTest::All(tests) => {
            let mut at: usize = 0;
            #[cfg_attr(verus_keep_ghost, verus_spec(
                invariant
                    *test == SkipTest::All(*tests), at <= tests.len(),
                    forall|column: &T| #[trigger] call_requires(sees, (column,)),
                    forall|column: &T, summary: C| #[trigger] call_requires(meets, (column, summary)),
                decreases tests.len() - at,
            ))]
            while at < tests.len() {
                match may_match(&tests[at], sees, meets) {
                    Ok(true) => {}
                    refused => return refused,
                }
                at += 1;
            }
            Ok(true)
        }
        SkipTest::Any(tests) => {
            let mut at: usize = 0;
            #[cfg_attr(verus_keep_ghost, verus_spec(
                invariant
                    *test == SkipTest::Any(*tests), at <= tests.len(),
                    forall|column: &T| #[trigger] call_requires(sees, (column,)),
                    forall|column: &T, summary: C| #[trigger] call_requires(meets, (column, summary)),
                    forall|i: int| 0 <= i < at ==> #[trigger] refuted(tests[i], sees, meets),
                decreases tests.len() - at,
            ))]
            while at < tests.len() {
                match may_match(&tests[at], sees, meets) {
                    Ok(false) => {}
                    kept => return kept,
                }
                at += 1;
            }
            Ok(false)
        }
        SkipTest::Column(column) => {
            let seen = sees(column);
            if !seen.summarized { return Ok(true); }
            let Some(summary) = seen.column else { return Ok(false) };
            if seen.empty { return Ok(false); }
            if seen.beside { return Ok(true); }
            meets(column, summary)
        }
    }
}
