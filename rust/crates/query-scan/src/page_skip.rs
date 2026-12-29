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
    /// The page has a summary that speaks to the test. A page without one says nothing.
    pub summarized: bool,
    /// The summary of the column. Where a summarized page has none, no row of it has what the test looks for.
    pub column: Option<C>,
    /// The column holds no value but null.
    pub empty: bool,
    /// The column may hold a value that the test accepts and that the summary of the tested kind does not cover.
    pub beside: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The test holds where `accepts` says which column tests hold.
#[verifier::opaque]
pub open spec fn holds<T>(test: SkipTest<T>, accepts: spec_fn(T) -> bool) -> bool
    decreases test,
{
    match test {
        SkipTest::Always => true,
        SkipTest::Never => false,
        SkipTest::All(tests) => forall|i: int| 0 <= i < tests@.len() ==> holds(#[trigger] tests@[i], accepts),
        SkipTest::Any(tests) => exists|i: int| 0 <= i < tests@.len() && holds(#[trigger] tests@[i], accepts),
        SkipTest::Column(column) => accepts(column),
    }
}

proof fn constant_tests<T>()
    ensures
        forall|accepts: spec_fn(T) -> bool| #[trigger] holds(SkipTest::Always, accepts),
        forall|accepts: spec_fn(T) -> bool| !#[trigger] holds(SkipTest::Never, accepts),
{
    reveal(holds);
}

/// The parts of a joined test.
pub open spec fn parts<T>(test: SkipTest<T>) -> Seq<SkipTest<T>> {
    match test { SkipTest::All(tests) => tests@, SkipTest::Any(tests) => tests@, _ => Seq::empty() }
}

pub open spec fn each_holds<T>(tests: Seq<SkipTest<T>>, accepts: spec_fn(T) -> bool) -> bool {
    forall|i: int| 0 <= i < tests.len() ==> #[trigger] holds(tests[i], accepts)
}

pub open spec fn some_holds<T>(tests: Seq<SkipTest<T>>, accepts: spec_fn(T) -> bool) -> bool {
    exists|i: int| 0 <= i < tests.len() && #[trigger] holds(tests[i], accepts)
}

/// One more test in a conjunction and in a disjunction.
proof fn one_more<T>(tests: Seq<SkipTest<T>>, last: SkipTest<T>, accepts: spec_fn(T) -> bool)
    ensures
        each_holds(tests.push(last), accepts) == (each_holds(tests, accepts) && holds(last, accepts)),
        some_holds(tests.push(last), accepts) == (some_holds(tests, accepts) || holds(last, accepts)),
{
    let more = tests.push(last);
    assert(more[tests.len() as int] == last);
    assert forall|i: int| 0 <= i < tests.len() implies #[trigger] more[i] == tests[i] by {}
    if each_holds(more, accepts) {
        assert forall|i: int| 0 <= i < tests.len() implies #[trigger] holds(tests[i], accepts) by { assert(holds(more[i], accepts)); }
        assert(holds(more[tests.len() as int], accepts));
    }
    if some_holds(tests, accepts) {
        let i = choose|i: int| 0 <= i < tests.len() && #[trigger] holds(tests[i], accepts);
        assert(holds(more[i], accepts));
    }
    if holds(last, accepts) { assert(holds(more[tests.len() as int], accepts)); }
    if some_holds(more, accepts) {
        let i = choose|i: int| 0 <= i < more.len() && #[trigger] holds(more[i], accepts);
        if i < tests.len() { assert(holds(tests[i], accepts)); }
    }
}

/// A joined test says of its parts what its name does.
proof fn a_joined_test_holds<T>(test: SkipTest<T>, accepts: spec_fn(T) -> bool)
    ensures
        test matches SkipTest::All(tests) ==> holds(test, accepts) == each_holds(tests@, accepts),
        test matches SkipTest::Any(tests) ==> holds(test, accepts) == some_holds(tests@, accepts),
{
    reveal(holds);
    match test {
        SkipTest::All(tests) => {
            if holds(test, accepts) {
                assert forall|i: int| 0 <= i < tests@.len() implies #[trigger] holds(tests@[i], accepts) by { let part = tests@[i]; }
            }
            if each_holds(tests@, accepts) {
                assert forall|i: int| 0 <= i < tests@.len() implies holds(#[trigger] tests@[i], accepts) by {}
            }
        },
        SkipTest::Any(tests) => {
            if holds(test, accepts) {
                let i = choose|i: int| 0 <= i < tests@.len() && holds(#[trigger] tests@[i], accepts);
                assert(holds(tests@[i], accepts));
            }
            if some_holds(tests@, accepts) {
                let i = choose|i: int| 0 <= i < tests@.len() && #[trigger] holds(tests@[i], accepts);
                assert(holds(tests@[i], accepts));
            }
        },
        _ => {},
    }
}

/// `made` gives the test of `value`, and `accepts` holds of it.
pub open spec fn wanted<V, T, F: Fn(&V) -> Option<T>>(value: V, made: F, accepts: spec_fn(T) -> bool) -> bool {
    forall|test: Option<T>| #[trigger] call_ensures(made, (&value,), test) ==> test is Some && accepts(test->Some_0)
}

/// `tests` has the test that `made` gives of `value`, if it gives one.
pub open spec fn told<V, T, F: Fn(&V) -> Option<T>>(value: V, made: F, tests: Seq<SkipTest<T>>) -> bool {
    exists|test: Option<T>| #[trigger] call_ensures(made, (&value,), test)
        && (test is Some ==> tests.contains(SkipTest::Column(test->Some_0)))
}

/// The summary refutes the test of `column`.
pub open spec fn column_refuted<T, C, E, S: Fn(&T) -> Seen<C>, M: Fn(&T, C) -> Result<bool, E>>(
    column: T, sees: S, meets: M,
) -> bool {
    exists|seen: Seen<C>| #[trigger] call_ensures(sees, (&column,), seen) && seen.summarized
        && (seen.column is None || seen.empty
            || (!seen.beside && call_ensures(meets, (&column, seen.column->0), Ok::<bool, E>(false))))
}

/// The summary refutes the whole test: one part of a conjunction, or every part of a disjunction.
#[verifier::opaque]
pub open spec fn refuted<T, C, E, S: Fn(&T) -> Seen<C>, M: Fn(&T, C) -> Result<bool, E>>(
    test: SkipTest<T>, sees: S, meets: M,
) -> bool
    decreases test,
{
    match test {
        SkipTest::Always => false,
        SkipTest::Never => true,
        SkipTest::All(tests) => exists|i: int| 0 <= i < tests@.len() && refuted(#[trigger] tests@[i], sees, meets),
        SkipTest::Any(tests) => forall|i: int| 0 <= i < tests@.len() ==> refuted(#[trigger] tests@[i], sees, meets),
        SkipTest::Column(column) => column_refuted(column, sees, meets),
    }
}

}

/// Whether the counts of a page say that each of its `rows` has a value in a column that holds `values` of them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (rows is Some && values is Some && rows->0 <= values->0),
))]
pub fn holds_every_row(rows: Option<i64>, values: Option<i64>) -> bool {
    match (rows, values) {
        (Some(rows), Some(values)) => rows <= values,
        _ => false,
    }
}

/// The conjunction of `tests`, without the parts that decide nothing. The parts come in no particular order.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures forall|accepts: spec_fn(T) -> bool| #[trigger] holds(out, accepts) == each_holds(tests@, accepts),
))]
pub fn all<T>(tests: Vec<SkipTest<T>>) -> SkipTest<T> {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost given = tests@; }
    let mut rest = tests;
    let mut kept: Vec<SkipTest<T>> = Vec::new();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant given == tests@, forall|accepts: spec_fn(T) -> bool| #[trigger] each_holds(given, accepts)
            == (each_holds(rest@, accepts) && each_holds(kept@, accepts)),
        decreases rest.len(),
    ))]
    while rest.len() > 0 {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = rest@; let ghost held = kept@; }
        if let Some(test) = rest.pop() {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(before =~= rest@.push(test));
                assert forall|accepts: spec_fn(T) -> bool| #[trigger] each_holds(given, accepts)
                    == (each_holds(rest@, accepts) && holds(test, accepts) && each_holds(held, accepts)) by {
                    one_more(rest@, test, accepts);
                }
                assert forall|accepts: spec_fn(T) -> bool| #[trigger] each_holds(held.push(test), accepts)
                    == (each_holds(held, accepts) && holds(test, accepts)) by { one_more(held, test, accepts); }
                constant_tests::<T>();
            }
            match test {
                SkipTest::Never => return SkipTest::Never,
                SkipTest::Always => {}
                part => kept.push(part),
            }
        }
    }
    if kept.len() == 1 {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|accepts: spec_fn(T) -> bool| #[trigger] each_holds(given, accepts) == holds(kept@[0], accepts) by {
                assert(each_holds(rest@, accepts));
                if each_holds(kept@, accepts) { assert(holds(kept@[0], accepts)); }
            }
        }
        if let Some(only) = kept.pop() { return only; }
    }
    #[cfg(verus_keep_ghost)]
    proof! { constant_tests::<T>(); }
    if kept.len() == 0 { return SkipTest::Always; }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|accepts: spec_fn(T) -> bool| #[trigger] holds(SkipTest::All(kept), accepts) == each_holds(kept@, accepts) by {
            a_joined_test_holds(SkipTest::All(kept), accepts);
        }
    }
    SkipTest::All(kept)
}

/// The disjunction of `tests`, without the parts that decide nothing. The parts come in no particular order.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures forall|accepts: spec_fn(T) -> bool| #[trigger] holds(out, accepts) == some_holds(tests@, accepts),
))]
pub fn any<T>(tests: Vec<SkipTest<T>>) -> SkipTest<T> {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost given = tests@; }
    let mut rest = tests;
    let mut kept: Vec<SkipTest<T>> = Vec::new();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant given == tests@, forall|accepts: spec_fn(T) -> bool| #[trigger] some_holds(given, accepts)
            == (some_holds(rest@, accepts) || some_holds(kept@, accepts)),
        decreases rest.len(),
    ))]
    while rest.len() > 0 {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = rest@; let ghost held = kept@; }
        if let Some(test) = rest.pop() {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(before =~= rest@.push(test));
                assert forall|accepts: spec_fn(T) -> bool| #[trigger] some_holds(given, accepts)
                    == (some_holds(rest@, accepts) || holds(test, accepts) || some_holds(held, accepts)) by {
                    one_more(rest@, test, accepts);
                }
                assert forall|accepts: spec_fn(T) -> bool| #[trigger] some_holds(held.push(test), accepts)
                    == (some_holds(held, accepts) || holds(test, accepts)) by { one_more(held, test, accepts); }
                constant_tests::<T>();
            }
            match test {
                SkipTest::Always => return SkipTest::Always,
                SkipTest::Never => {}
                part => kept.push(part),
            }
        }
    }
    if kept.len() == 1 {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|accepts: spec_fn(T) -> bool| #[trigger] some_holds(given, accepts) == holds(kept@[0], accepts) by {
                assert(!some_holds(rest@, accepts));
                if holds(kept@[0], accepts) { assert(some_holds(kept@, accepts)); }
            }
        }
        if let Some(only) = kept.pop() { return only; }
    }
    #[cfg(verus_keep_ghost)]
    proof! { constant_tests::<T>(); }
    if kept.len() == 0 { return SkipTest::Never; }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|accepts: spec_fn(T) -> bool| #[trigger] holds(SkipTest::Any(kept), accepts) == some_holds(kept@, accepts) by {
            a_joined_test_holds(SkipTest::Any(kept), accepts);
        }
    }
    SkipTest::Any(kept)
}

/// The test of a column that must have one of `values`, by the test that `made` gives of each. `made` gives none for a value
/// that satisfies nobody.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|value: &V| #[trigger] call_requires(made, (value,)),
    ensures forall|accepts: spec_fn(T) -> bool, i: int| 0 <= i < values@.len() && wanted(#[trigger] values@[i], made, accepts)
        ==> #[trigger] holds(out, accepts),
))]
pub fn one_of<V, T, F: Fn(&V) -> Option<T>>(values: &[V], made: F) -> SkipTest<T> {
    let mut tests: Vec<SkipTest<T>> = Vec::new();
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= values@.len(),
            forall|value: &V| #[trigger] call_requires(made, (value,)),
            forall|i: int| 0 <= i < at ==> told(#[trigger] values@[i], made, tests@),
        decreases values@.len() - at,
    ))]
    while at < values.len() {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = tests@; }
        let test = made(&values[at]);
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost given = test; }
        if let Some(test) = test { tests.push(SkipTest::Column(test)); }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|one: SkipTest<T>| #[trigger] before.contains(one) implies tests@.contains(one) by {
                let k = choose|k: int| 0 <= k < before.len() && before[k] == one;
                assert(tests@[k] == one);
            }
            assert forall|i: int| 0 <= i < at + 1 implies told(#[trigger] values@[i], made, tests@) by {
                if i < at {
                    assert(told(values@[i], made, before));
                    let held = choose|held: Option<T>| #[trigger] call_ensures(made, (&values@[i],), held)
                        && (held is Some ==> before.contains(SkipTest::Column(held->Some_0)));
                    assert(call_ensures(made, (&values@[i],), held));
                } else {
                    assert(call_ensures(made, (&values@[i],), given));
                    if given is Some { assert(tests@[before.len() as int] == SkipTest::Column(given->Some_0)); }
                }
            }
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|accepts: spec_fn(T) -> bool, i: int| 0 <= i < values@.len() && wanted(#[trigger] values@[i], made, accepts)
            implies #[trigger] some_holds(tests@, accepts) by {
            assert(told(values@[i], made, tests@));
            let test = choose|test: Option<T>| #[trigger] call_ensures(made, (&values@[i],), test)
                && (test is Some ==> tests@.contains(SkipTest::Column(test->Some_0)));
            assert(test is Some && accepts(test->Some_0));
            let k = choose|k: int| 0 <= k < tests@.len() && tests@[k] == SkipTest::Column(test->Some_0);
            assert(holds(tests@[k], accepts)) by { reveal(holds); }
        }
    }
    any(tests)
}

/// Whether the page may hold a row that satisfies `test`. `sees` reads the page's summary for the test of a column, and
/// `meets` asks whether the values that the column's summary covers may satisfy it. `meets` is asked only where the answer
/// matters.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall|column: &T| #[trigger] call_requires(sees, (column,)),
        forall|column: &T, summary: C| #[trigger] call_requires(meets, (column, summary)),
    ensures out matches Ok(may) ==> (!may ==> refuted(*test, sees, meets)),
    decreases *test,
))]
pub fn may_match<T, C, E, S, M>(test: &SkipTest<T>, sees: S, meets: M) -> Result<bool, E>
where
    S: Fn(&T) -> Seen<C> + Copy,
    M: Fn(&T, C) -> Result<bool, E> + Copy,
{
    #[cfg(verus_keep_ghost)]
    proof! { reveal(refuted); }
    match test {
        SkipTest::Always => Ok(true),
        SkipTest::Never => Ok(false),
        SkipTest::All(tests) => {
            let mut at: usize = 0;
            #[cfg_attr(verus_keep_ghost, verus_spec(
                invariant
                    *test == SkipTest::All(*tests), at <= tests@.len(),
                    forall|column: &T| #[trigger] call_requires(sees, (column,)),
                    forall|column: &T, summary: C| #[trigger] call_requires(meets, (column, summary)),
                decreases tests@.len() - at,
            ))]
            while at < tests.len() {
                #[cfg(verus_keep_ghost)]
                proof! {
                    reveal(refuted);
                    assert(parts(*test) == tests@);
                    assert(tests@[at as int] == tests[at as int]);
                }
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
                    *test == SkipTest::Any(*tests), at <= tests@.len(),
                    forall|column: &T| #[trigger] call_requires(sees, (column,)),
                    forall|column: &T, summary: C| #[trigger] call_requires(meets, (column, summary)),
                    forall|i: int| 0 <= i < at ==> refuted(#[trigger] tests@[i], sees, meets),
                decreases tests@.len() - at,
            ))]
            while at < tests.len() {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(parts(*test) == tests@);
                    assert(tests@[at as int] == tests[at as int]);
                }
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
