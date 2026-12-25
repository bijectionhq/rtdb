//! Plain plan and test descriptions that the rules of [`crate::rule_shapes`] inspect and build.
//!
//! Each rule takes finite facts about the top operators and tests of a query and returns a [`Built`] plan shape naming the
//! Lean rule's output structure. [`cheapest_first`] and [`by_column`] order tests while preserving every test (and, for
//! scans, the relative order of tests that can fail).

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, std_specs::iter::IteratorSpec};

use crate::apply_push::ApplyKind;
use crate::join_push::JoinKind;
use crate::test_stages::Stage;

/// A test together with the facts about it that the rules check.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct TestInfo<T> {
    pub expr: T,
    /// Fails for no row (Lean `Failures.Never`).
    pub total: bool,
    /// Answers alike however often it is asked (not volatile).
    pub is_steady: bool,
    /// Reads only columns of the left (or sole) input.
    pub binds_left: bool,
    /// Reads only columns of the right (or dependent) input.
    pub binds_right: bool,
    /// Reads only columns of the child operator's output.
    pub binds_input: bool,
    /// Cost `(columns_read, ast_nodes)` used to order selections.
    pub cost: (usize, usize),
}

/// A test already attached to a scan, with its relation to the candidate test.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct ScanTest<T> {
    pub expr: T,
    pub total: bool,
    pub same_columns: bool,
    pub holds_test: bool,
    pub column: Option<usize>,
}

/// A test constructed by a rule from given tests.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum BuiltTest<T> {
    Given(T),
    /// Both tests in any order (`And`).
    Both(T, T),
    /// `second` for rows that pass `first` (`then`).
    Then(T, T),
    /// A non-empty stage of conjuncts combined beside each other.
    Stage(Stage<T>),
}

/// A scan predicate entry carrying its failure and column-ordering metadata.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct ScanEntry<T> {
    pub test: BuiltTest<T>,
    pub total: bool,
    pub column: Option<usize>,
}

/// Sort keys of a bounded sort (`Page`), or none when unordered.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum OutputOrder<O> {
    Given(O),
    None,
}

/// An input with a stack of selections over it, the first one lowest.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Selected<P, T> {
    pub input: P,
    pub tests: Vec<T>,
}

/// An input with an optional single-stage selection over it.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct OptionalSelection<P, T> {
    pub input: P,
    pub test: Option<Stage<T>>,
}

/// Whether the operator under a selection is an apply or a mark.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ApplyTarget {
    Apply(ApplyKind),
    Mark,
}

/// Which input side a binding check refers to.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Side {
    Left,
    Right,
}

/// The rewritten plan shape produced by a rule in [`crate::rule_shapes`].
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Built<P, T, O, B> {
    /// Keep an existing plan unchanged.
    Keep(P),
    /// Empty rows with the schema of `of`.
    Empty { of: P },
    /// One selection over `input`.
    Select { test: BuiltTest<T>, input: P },
    /// A stack of selections over `input`, first lowest.
    Stack(Selected<P, T>),
    /// A join with optional selections pushed into each side.
    Join {
        kind: JoinKind,
        on: Option<BuiltTest<T>>,
        left: Selected<P, T>,
        right: Selected<P, T>,
    },
    /// An apply or mark rebuilt over optionally selected `input` and `dependent`, with an optional selection above.
    OverBoth {
        node: P,
        input: OptionalSelection<P, T>,
        dependent: OptionalSelection<P, T>,
        above: Option<Stage<T>>,
    },
    /// A projection or expansion rebuilt over one selection on `input`, optionally with an outer selection above.
    OverSelect {
        node: P,
        input: P,
        below: T,
        above: Option<T>,
    },
    /// A projection rebuilt over a slice on `input`.
    OverSlice {
        node: P,
        input: P,
        offset: Option<B>,
        fetch: Option<B>,
    },
    /// A bounded sort (`SortLimit`).
    Page {
        order: OutputOrder<O>,
        offset: Option<B>,
        fetch: Option<B>,
        input: P,
    },
    /// A scan rebuilt with its updated tests.
    Scan {
        node: P,
        tests: Vec<ScanEntry<T>>,
    },
    /// A join or mark rebuilt under a restated condition.
    Under {
        node: P,
        on: Option<T>,
    },
    /// A mark rewritten as a selection on its input with a true mark column added.
    WithTrueMark {
        mark: P,
        input: P,
        member: T,
    },
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn binds_side<T>(test: TestInfo<T>, side: Side) -> bool {
    match side {
        Side::Left => test.binds_left,
        Side::Right => test.binds_right,
    }
}

pub open spec fn all_bind_side<T>(tests: Seq<TestInfo<T>>, side: Side) -> bool {
    forall|at: int| 0 <= at < tests.len() ==> binds_side(#[trigger] tests[at], side)
}

pub open spec fn all_bind_input<T>(tests: Seq<TestInfo<T>>) -> bool {
    forall|at: int| 0 <= at < tests.len() ==> (#[trigger] tests[at]).binds_input
}

pub open spec fn exprs_of<T>(tests: Seq<TestInfo<T>>) -> Seq<T> {
    tests.map_values(|t: TestInfo<T>| t.expr)
}

/// The tests that can fail, in their order.
pub open spec fn can_fail<T>(tests: Seq<ScanEntry<T>>) -> Seq<BuiltTest<T>> {
    tests.filter(|e: ScanEntry<T>| !e.total).map_values(|e: ScanEntry<T>| e.test)
}

pub open spec fn entry_tests<T>(tests: Seq<ScanEntry<T>>) -> Seq<BuiltTest<T>> {
    tests.map_values(|e: ScanEntry<T>| e.test)
}

pub open spec fn cost_less(a: (usize, usize), b: (usize, usize)) -> bool {
    a.0 < b.0 || (a.0 == b.0 && a.1 < b.1)
}

pub open spec fn col_less(a: Option<usize>, b: Option<usize>) -> bool {
    match (a, b) {
        (None, Some(_)) => true,
        (Some(x), Some(y)) => x < y,
        _ => false,
    }
}

proof fn adjacent_swap_keeps_multiset<E>(before: Seq<E>, after: Seq<E>, i: int)
    requires
        0 <= i && i + 1 < before.len(),
        after.len() == before.len(),
        after[i] == before[i + 1],
        after[i + 1] == before[i],
        forall|k: int| 0 <= k < before.len() && k != i && k != i + 1 ==> #[trigger] after[k] == before[k],
    ensures
        after.to_multiset() == before.to_multiset(),
{
    broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};
    let pre = before.take(i);
    let suf = before.skip(i + 2);
    let ab = seq![before[i], before[i + 1]];
    let ba = seq![before[i + 1], before[i]];
    assert(before =~= pre + ab + suf);
    assert(after =~= pre + ba + suf);
    assert(ab =~= seq![before[i]].push(before[i + 1]));
    assert(ba =~= seq![before[i + 1]].push(before[i]));
    assert(seq![before[i]] =~= Seq::<E>::empty().push(before[i]));
    assert(seq![before[i + 1]] =~= Seq::<E>::empty().push(before[i + 1]));
    assert(ab.to_multiset() =~= ba.to_multiset());
    vstd::seq_lib::lemma_multiset_commutative(pre, ab);
    vstd::seq_lib::lemma_multiset_commutative(pre + ab, suf);
    vstd::seq_lib::lemma_multiset_commutative(pre, ba);
    vstd::seq_lib::lemma_multiset_commutative(pre + ba, suf);
}

proof fn filter_all_false<E>(s: Seq<E>, p: spec_fn(E) -> bool)
    requires forall|k: int| 0 <= k < s.len() ==> !p(#[trigger] s[k]),
    ensures s.filter(p) == Seq::<E>::empty(),
    decreases s.len(),
{
    if s.len() > 0 {
        let init = s.drop_last();
        assert(s =~= init.push(s.last()));
        assert forall|k: int| 0 <= k < init.len() implies !p(#[trigger] init[k]) by {
            assert(init[k] == s[k]);
        }
        filter_all_false(init, p);
        init.lemma_filter_push(s.last(), p);
        assert(s.filter(p) =~= Seq::<E>::empty());
    }
}

proof fn filter_concat_kept<E>(a: Seq<E>, b: Seq<E>, p: spec_fn(E) -> bool)
    requires
        forall|k: int| 0 <= k < a.len() ==> !p(#[trigger] a[k]),
        forall|k: int| 0 <= k < b.len() ==> p(#[trigger] b[k]),
    ensures
        (a + b).filter(p) == b,
    decreases b.len(),
{
    if b.len() == 0 {
        assert(a + b =~= a);
        filter_all_false(a, p);
    } else {
        let init = b.drop_last();
        assert forall|k: int| 0 <= k < init.len() implies p(#[trigger] init[k]) by {
            assert(init[k] == b[k]);
        }
        filter_concat_kept(a, init, p);
        assert(b =~= init.push(b.last()));
        assert(a + b =~= (a + init).push(b.last()));
        (a + init).lemma_filter_push(b.last(), p);
        assert((a + b).filter(p) =~= b);
    }
}

} // verus!

/// Orders tests with the cheapest first, keeping every test with its exact multiplicity.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out@.to_multiset() == tests@.to_multiset(),
        forall|at: int| 0 <= at < out@.len() ==> tests@.contains(#[trigger] out@[at]),
))]
pub fn cheapest_first<T>(mut tests: Vec<TestInfo<T>>) -> Vec<TestInfo<T>> {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost initial = tests@; }
    let n = tests.len();
    let mut i: usize = 1;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            1 <= i,
            n == tests@.len(),
            tests@.to_multiset() == initial.to_multiset(),
            forall|at: int| 0 <= at < n ==> initial.contains(#[trigger] tests@[at]),
        decreases if n >= i { n - i } else { 0 },
    ))]
    while i < n {
        let mut j: usize = i;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                0 <= j <= i < n,
                n == tests@.len(),
                tests@.to_multiset() == initial.to_multiset(),
                forall|at: int| 0 <= at < n ==> initial.contains(#[trigger] tests@[at]),
            decreases j,
        ))]
        while j > 0 {
            let cur = tests[j].cost;
            let prev = tests[j - 1].cost;
            if !(cur.0 < prev.0 || (cur.0 == prev.0 && cur.1 < prev.1)) {
                break;
            }
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost before = tests@; }
            tests.swap(j - 1, j);
            #[cfg(verus_keep_ghost)]
            proof! {
                adjacent_swap_keeps_multiset(before, tests@, j - 1);
                assert forall|at: int| 0 <= at < n implies initial.contains(#[trigger] tests@[at]) by {
                    let src = if at == j - 1 { j as int } else if at == j { j - 1 } else { at };
                    assert(tests@[at] == before[src]);
                }
            }
            j -= 1;
        }
        i += 1;
    }
    tests
}

/// Orders scan tests so those that cannot fail stand first (ordered by column), and those that can fail follow in their
/// exact original order.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out@.to_multiset() == tests@.to_multiset(),
        can_fail(out@) == can_fail(tests@),
))]
pub fn by_column<T>(tests: Vec<ScanEntry<T>>) -> Vec<ScanEntry<T>> {
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all = tests@;
        let ghost mut count: int = 0;
        let ghost fails = |e: ScanEntry<T>| !e.total;
    }
    let mut certain: Vec<ScanEntry<T>> = Vec::new();
    let mut failing: Vec<ScanEntry<T>> = Vec::new();
    let mut waiting = tests.into_iter();
    #[cfg(verus_keep_ghost)]
    proof! {
        broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};
        assert(all.skip(0) =~= all);
        assert(all.take(0) =~= Seq::<ScanEntry<T>>::empty());
        assert(certain@.to_multiset().add(failing@.to_multiset()) =~= all.take(0).to_multiset());
        assert(failing@ =~= all.take(0).filter(fails));
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            0 <= count <= all.len(),
            fails == (|e: ScanEntry<T>| !e.total),
            IteratorSpec::remaining(&waiting) == all.skip(count),
            certain@.to_multiset().add(failing@.to_multiset()) == all.take(count).to_multiset(),
            forall|k: int| 0 <= k < certain@.len() ==> (#[trigger] certain@[k]).total,
            forall|k: int| 0 <= k < failing@.len() ==> !(#[trigger] failing@[k]).total,
            failing@ == all.take(count).filter(fails),
        ensures
            count == all.len(),
        decreases all.len() - count,
    ))]
    loop {
        let Some(entry) = waiting.next() else { break };
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost had_certain = certain@;
            let ghost had_failing = failing@;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(all.skip(count)[0] == all[count]);
            assert(entry == all[count]);
            assert(all.skip(count).skip(1) =~= all.skip(count + 1));
            assert(all.take(count + 1) =~= all.take(count).push(entry));
            all.take(count).lemma_filter_push(entry, fails);
        }
        if entry.total {
            certain.push(entry);
        } else {
            failing.push(entry);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};
            assert(certain@.to_multiset().add(failing@.to_multiset()) =~= all.take(count + 1).to_multiset());
            assert(fails(entry) == !entry.total);
            assert(all.take(count + 1).filter(fails) == all.take(count).push(entry).filter(fails));
            if entry.total {
                assert(had_failing + Seq::<ScanEntry<T>>::empty() =~= had_failing);
            } else {
                assert(had_failing + seq![entry] =~= had_failing.push(entry));
            }
            assert(failing@ =~= all.take(count + 1).filter(fails));
            count = count + 1;
        }
    }
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost initial_certain = certain@; }
    let n = certain.len();
    let mut i: usize = 1;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            1 <= i,
            n == certain@.len(),
            certain@.to_multiset() == initial_certain.to_multiset(),
            forall|k: int| 0 <= k < n ==> (#[trigger] certain@[k]).total,
        decreases if n >= i { n - i } else { 0 },
    ))]
    while i < n {
        let mut j: usize = i;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                0 <= j <= i < n,
                n == certain@.len(),
                certain@.to_multiset() == initial_certain.to_multiset(),
                forall|k: int| 0 <= k < n ==> (#[trigger] certain@[k]).total,
            decreases j,
        ))]
        while j > 0 {
            let earlier_col = match (certain[j].column, certain[j - 1].column) {
                (None, Some(_)) => true,
                (Some(x), Some(y)) => x < y,
                _ => false,
            };
            if !earlier_col {
                break;
            }
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost before = certain@; }
            certain.swap(j - 1, j);
            #[cfg(verus_keep_ghost)]
            proof! {
                adjacent_swap_keeps_multiset(before, certain@, j - 1);
                assert forall|k: int| 0 <= k < n implies (#[trigger] certain@[k]).total by {
                    let src = if k == j - 1 { j as int } else if k == j { j - 1 } else { k };
                    assert(certain@[k] == before[src]);
                }
            }
            j -= 1;
        }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost sorted_certain = certain@;
        let ghost kept_failing = failing@;
    }
    certain.append(&mut failing);
    #[cfg(verus_keep_ghost)]
    proof! {
        broadcast use vstd::multiset::group_multiset_axioms;
        assert(all.take(all.len() as int) =~= all);
        assert(certain@ =~= sorted_certain + kept_failing);
        vstd::seq_lib::lemma_multiset_commutative(sorted_certain, kept_failing);
        assert(certain@.to_multiset() =~= all.to_multiset());
        filter_concat_kept(sorted_certain, kept_failing, fails);
        assert(certain@.filter(fails) =~= all.filter(fails));
        assert(can_fail(certain@) =~= can_fail(all));
    }
    certain
}
