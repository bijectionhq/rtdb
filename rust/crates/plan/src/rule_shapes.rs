//! The plan that each rule builds, for the query that it is given.
//!
//! Each rule of [`crate::rules`] is a function here that inspects plain facts about the query's top operators, checks the
//! conditions of its Lean rule and returns a [`Built`] plan shape. Its contract names the shapes of both with the
//! constructors of the Lean rule, and holds the conditions that the Lean rule has as premises. `RTDB.Query.Plan` and
//! `RTDB.Query.Failures` prove of those shapes that the plan keeps the rows of the query and fails only if the query could.
//! `verification/rtdb/plan_rules.tsv` pairs each rule with its contract and its law. Verus area `rule_shapes` checks the code.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, std_specs::iter::IteratorSpec};

use crate::{apply_push::{self, ApplyKind}, join_push::{self, JoinKind}};
use crate::one_page::{Page, one_page};
use crate::plan_shape::{ApplyTarget, Built, BuiltTest, OptionalSelection, OutputOrder, ScanEntry, ScanTest, Selected, Side, TestInfo, by_column, cheapest_first};
use crate::selection_step::moves_below;
use crate::test_places::{Parted, Place, Placed, parted, placed, stacked};
use crate::test_stages::{Stage, one_stage};
#[cfg(verus_keep_ghost)]
use crate::{join_push::{condition_kept_of, null_extended, preserved_of}, plan_shape::{all_bind_side, binds_side, can_fail, exprs_of},
    test_places::{going, going_binds, is_bound, over}};

/// Facts about `SELECT test OVER JOIN(kind, on, left, right)`.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct SelectJoin<P, T> {
    pub test: TestInfo<T>,
    pub kind: JoinKind,
    pub on: Option<TestInfo<T>>,
    pub left: P,
    pub right: P,
}

/// Facts about `JOIN(kind, on, left, right)` for pushing conjuncts of `on`.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct ConditionJoin<P, T> {
    pub kind: JoinKind,
    pub is_steady: bool,
    pub own: Vec<TestInfo<T>>,
    pub further: Vec<TestInfo<T>>,
    pub left_fixed: bool,
    pub right_fixed: bool,
    pub left: P,
    pub right: P,
}

/// Facts about `SELECT test OVER JOIN(Inner, on, left, right)` for pushing constant equalities.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct SelectConstantsJoin<P, T> {
    pub test: TestInfo<T>,
    pub compares_constant: bool,
    pub kind: JoinKind,
    pub on: Option<TestInfo<T>>,
    pub input_fixed: bool,
    pub further: Vec<TestInfo<T>>,
    pub left: P,
    pub right: P,
}

/// Facts about `SELECT conjuncts OVER APPLY/MARK(input, dependent)`.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct SelectApply<P, T> {
    pub applied: P,
    pub target: ApplyTarget,
    pub input: P,
    pub dependent: P,
    pub atoms: Vec<TestInfo<T>>,
}

/// Facts about `SELECT constant_test OVER input`.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct SelectConstant<P> {
    pub passes: Option<bool>,
    pub input: P,
    pub is_rows: bool,
    pub rows_none: bool,
    pub rows_known: bool,
}

/// Facts about `SELECT conjunction OVER input` for splitting into stacked selections.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct SplitSelection<P, T> {
    pub input: P,
    pub is_steady: bool,
    pub conjunct_count: usize,
    pub total: Vec<TestInfo<T>>,
    pub partial: Option<T>,
    pub consequences: Vec<TestInfo<T>>,
}

/// Facts about `SELECT test OVER SELECT first OVER input`.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct TwoSelections<P, T> {
    pub test: TestInfo<T>,
    pub first: TestInfo<T>,
    pub input: P,
}

/// Facts about `SELECT test OVER PROJECT(input)`.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct SelectProject<P, T> {
    pub is_steady: bool,
    pub projection: P,
    pub input: P,
    pub is_copying: bool,
    pub below: Option<T>,
}

/// Facts about `SELECT test OVER PROJECT(input)` with a weaker backfill test.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct RestrictProject<P, T> {
    pub test: TestInfo<T>,
    pub projection: P,
    pub input: P,
    pub is_copying: bool,
    pub weaker: Option<TestInfo<T>>,
}

/// Facts about `SELECT test OVER EXPAND(outer, input)`.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct SelectExpand<P, T> {
    pub test: TestInfo<T>,
    pub expansion: P,
    pub outer: bool,
    pub input: P,
}

/// Facts about `SLICE(offset, fetch) OVER PROJECT(input)`.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct SliceProject<P, B> {
    pub offset: Option<B>,
    pub fetch: Option<B>,
    pub projection: P,
    pub is_copying: bool,
    pub input: P,
}

/// Facts about `SLICE(offset, fetch) OVER PAGE(order, inner_offset, inner_fetch, input)`.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct FuseBounds<P, O, B> {
    pub offset: Option<B>,
    pub fetch: Option<B>,
    pub order: O,
    pub inner_offset: Option<B>,
    pub inner_fetch: Option<B>,
    pub input: P,
}

/// Facts about `SORT(order, input)`.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct SortOnly<P, O> {
    pub order: O,
    pub input: P,
}

/// Facts about `SLICE(offset, fetch, input)`.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct SliceOnly<P, B> {
    pub offset: Option<B>,
    pub fetch: Option<B>,
    pub input: P,
}

/// Facts about `SELECT test OVER SCAN(tests)`.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct SelectScan<P, T> {
    pub test: T,
    pub is_steady: bool,
    pub test_reads_one: bool,
    pub test_total: bool,
    pub test_column: Option<usize>,
    pub scan: P,
    pub tests: Vec<ScanTest<T>>,
}

/// Facts about `JOIN/MARK` under a staged condition.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct RestateCondition<P, T> {
    pub node: P,
    pub is_steady: bool,
    pub restated: Option<Option<T>>,
}

/// Facts about `PROJECT OVER PROJECT`.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct FuseProjections<P> {
    pub keeps_draws: bool,
    pub composed: Option<P>,
}

/// Facts about `SELECT test OVER MARK(input)`.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct SelectMembership<P, T> {
    pub is_steady: bool,
    pub marked: P,
    pub input: P,
    pub member: Option<TestInfo<T>>,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn steady_condition<T>(on: Option<TestInfo<T>>) -> bool {
    on matches Some(on) ==> on.is_steady
}

/// Whether the join can leave out a row of the side that a selection moves into.
pub open spec fn leaves_out(kind: JoinKind) -> bool {
    !(kind is Left || kind is Right || kind is Full || kind is Single)
}

/// Lean `Rule.selectBelowJoinLeft` (`left_side`) and `Rule.selectBelowJoinRight`.
pub open spec fn selected_below_join<P, T>(new: Built<P, T, (), ()>, query: SelectJoin<P, T>, left_side: bool) -> bool {
    match new {
        Built::Join { kind, on, left, right } => {
            let side_bound = if left_side { query.test.binds_left } else { query.test.binds_right };
            &&& kind == query.kind
            &&& on == match query.on { Some(o) => Some(BuiltTest::Given(o.expr)), None => None }
            &&& over(left, query.left, if left_side { seq![query.test.expr] } else { Seq::empty() })
            &&& over(right, query.right, if left_side { Seq::empty() } else { seq![query.test.expr] })
            &&& !null_extended(preserved_of(query.kind), left_side)
            &&& side_bound && query.test.is_steady && steady_condition(query.on)
            &&& (query.test.total || !leaves_out(query.kind))
        },
        _ => false,
    }
}

/// Lean `Rule.selectIntoCondition`, over the pairs of an inner join, and `Rule.innerIsCross` before it.
pub open spec fn selected_into_condition<P, T>(new: Built<P, T, (), ()>, query: SelectJoin<P, T>) -> bool {
    match new {
        Built::Join { kind, on, left, right } => {
            &&& (query.kind is Inner || query.kind is Cross) && kind is Inner
            &&& over(left, query.left, Seq::empty()) && over(right, query.right, Seq::empty())
            &&& on == Some(match query.on {
                Some(o) => BuiltTest::Both(o.expr, query.test.expr),
                None => BuiltTest::Given(query.test.expr),
            })
            &&& query.test.binds_input && query.test.is_steady && steady_condition(query.on)
            &&& (query.test.total || query.on is None)
        },
        _ => false,
    }
}

/// The place of a conjunct of a condition: Lean `Rule.conditionIntoLeft`, `Rule.conditionIntoRight`, or where it stood.
pub open spec fn conjunct_goes<T>(one: (Place, TestInfo<T>), kind: JoinKind) -> bool {
    &&& is_bound(one)
    &&& one.0 is Left ==> !(kind is Single) && !null_extended(condition_kept_of(kind), false) && one.1.total
    &&& one.0 is Right ==> !(kind is Single) && !null_extended(condition_kept_of(kind), true) && one.1.total
}

pub open spec fn tests_of<T>(placed: Seq<(Place, T)>) -> Seq<T> {
    Seq::new(placed.len(), |at: int| placed[at].1)
}

pub open spec fn stage_of<T>(tests: Seq<T>, built: Option<BuiltTest<T>>) -> bool {
    match built {
        None => tests.len() == 0,
        Some(BuiltTest::Stage(s)) => s.all() == tests,
        _ => false,
    }
}

pub open spec fn opt_stage<T>(tests: Seq<T>, built: Option<Stage<T>>) -> bool {
    match built {
        None => tests.len() == 0,
        Some(s) => s.all() == tests,
    }
}

/// `tests` are the conjuncts of the condition, and behind them those of an inner join that they or the inputs imply (Lean
/// `Rule.restateCondition`).
pub open spec fn restates<T>(tests: Seq<TestInfo<T>>, kind: JoinKind, own: Seq<TestInfo<T>>, further: Seq<TestInfo<T>>) -> bool {
    &&& own.len() <= tests.len() && tests.take(own.len() as int) == own
    &&& tests.len() > own.len() ==> kind is Inner && tests == own + further
}

pub open spec fn condition_dealt_out<P, T>(
    new: Built<P, T, (), ()>, query: ConditionJoin<P, T>, tests: Seq<(Place, TestInfo<T>)>,
) -> bool {
    match new {
        Built::Join { kind, on, left, right } => {
            &&& query.is_steady
            &&& restates(tests_of(tests), query.kind, query.own@, query.further@)
            &&& forall|at: int| 0 <= at < tests.len() ==> conjunct_goes(#[trigger] tests[at], query.kind)
            &&& over(left, query.left, exprs_of(going(tests, Place::Left)))
            &&& over(right, query.right, exprs_of(going(tests, Place::Right)))
            &&& stage_of(exprs_of(going(tests, Place::Above)), on)
            &&& kind == if query.kind is Inner && on is None { JoinKind::Cross } else { query.kind }
        },
        _ => false,
    }
}

/// The test goes to the side whose columns it reads, and cannot fail.
pub open spec fn constant_goes<T>(one: (Place, TestInfo<T>)) -> bool {
    !(one.0 is Above) && is_bound(one) && one.1.total
}

/// Lean `Rule.selectBelowInner`: the test, and the same constant for the columns that the condition makes equal to it.
pub open spec fn constants_dealt_out<P, T>(
    new: Built<P, T, (), ()>, query: SelectConstantsJoin<P, T>, tests: Seq<(Place, TestInfo<T>)>,
) -> bool {
    match new {
        Built::Join { kind, on, left, right } => {
            &&& query.kind is Inner && kind is Inner && query.on is Some
            &&& on == Some(BuiltTest::Given(query.on->0.expr))
            &&& query.test.is_steady && steady_condition(query.on) && query.input_fixed
            &&& tests.len() > 0 && tests[0].1 == query.test
            &&& forall|at: int| 0 <= at < tests.len() ==> constant_goes(#[trigger] tests[at])
            &&& forall|at: int| 1 <= at < tests.len() ==> query.further@.contains((#[trigger] tests[at]).1)
            &&& over(left, query.left, exprs_of(going(tests, Place::Left)))
            &&& over(right, query.right, exprs_of(going(tests, Place::Right)))
        },
        _ => false,
    }
}

/// Whether a selection on the input's columns (`outer`) or on those of the dependent rows moves beneath the operator (Lean
/// `ApplyKind.selectionMoves`). A mark keeps each input row, once.
pub open spec fn moves_beneath(target: ApplyTarget, outer: bool) -> bool {
    match target {
        ApplyTarget::Apply(kind) => kind is Inner
            || outer && (kind is Left || kind is Semi || kind is Anti || kind is Exists || kind is Mark),
        ApplyTarget::Mark => outer,
    }
}

/// Whether the apply can leave out an input row for the dependent rows that it has or lacks.
pub open spec fn drops_input(target: ApplyTarget) -> bool {
    target matches ApplyTarget::Apply(kind) && (kind is Inner || kind is Semi || kind is Anti)
}

/// Lean `Semantics.selection_on_apply_input` and `Semantics.selection_on_apply_dependent`: one that can fail goes to the
/// input with all the others or not at all, because any of them can be false for a row that it fails for.
pub open spec fn conjunct_goes_beneath<T>(one: (Place, TestInfo<T>), target: ApplyTarget, all_go: bool) -> bool {
    &&& is_bound(one)
    &&& one.0 is Left ==> moves_beneath(target, true) && one.1.is_steady
        && (one.1.total || all_go && !drops_input(target))
    &&& one.0 is Right ==> moves_beneath(target, false) && one.1.is_steady && one.1.total
}

pub open spec fn selected_beneath_apply<P, T>(
    new: Built<P, T, (), ()>, query: SelectApply<P, T>, tests: Seq<(Place, TestInfo<T>)>,
) -> bool {
    match new {
        Built::OverBoth { node, input, dependent, above } => {
            let all_go = forall|at: int| 0 <= at < tests.len() ==> (#[trigger] tests[at]).0 is Left;
            &&& node == query.applied
            &&& tests_of(tests) == query.atoms@
            &&& forall|at: int| 0 <= at < tests.len()
                ==> conjunct_goes_beneath(#[trigger] tests[at], query.target, all_go)
            &&& input.input == query.input && opt_stage(exprs_of(going(tests, Place::Left)), input.test)
            &&& dependent.input == query.dependent && opt_stage(exprs_of(going(tests, Place::Right)), dependent.test)
            &&& opt_stage(exprs_of(going(tests, Place::Above)), above)
        },
        _ => false,
    }
}

/// Tests that all bind a side keep that property when assembled into one stage.
pub proof fn together_binds<T>(tests: Seq<TestInfo<T>>, side: Side)
    requires
        tests.len() > 0,
        all_bind_side(tests, side),
    ensures
        forall|at: int| 0 <= at < tests.len() ==> binds_side(#[trigger] tests[at], side),
{
}

/// Lean `Rule.selectAll` and `Rule.selectNone`.
pub open spec fn selected_by_constant<P>(new: Built<P, (), (), ()>, query: SelectConstant<P>) -> bool {
    ||| query.passes == Some(true) && new == Built::Keep(query.input)
    ||| query.passes == Some(false) && query.is_rows && query.rows_known
        && (if query.rows_none { new == Built::Keep(query.input) } else { new == (Built::Empty { of: query.input }) })
}

/// Lean `Rule.splitSelection` for each test of the stack but the first, over `Rule.restateSelection` of the conjunction with
/// what follows from it. Those that can fail stay one test, above all others.
pub open spec fn split_as<P, T>(
    new: Built<P, T, (), ()>, query: SplitSelection<P, T>, further: Seq<TestInfo<T>>, stack: Seq<T>,
) -> bool {
    match new {
        Built::Stack(sel) => {
            let lower = if query.partial is Some { stack.drop_last() } else { stack };
            &&& query.is_steady && query.conjunct_count >= 2
            &&& forall|at: int| 0 <= at < further.len() ==> query.consequences@.contains(#[trigger] further[at]) && further[at].total
            &&& lower.to_multiset() == exprs_of(query.total@ + further).to_multiset()
            &&& query.partial matches Some(partial) ==> stack.len() > 0 && stack.last() == partial
            &&& over(sel, query.input, stack)
        },
        _ => false,
    }
}

/// Lean `Rule.mergeSelections`: the lower test is asked first.
pub open spec fn merged<P, T>(new: Built<P, T, (), ()>, query: TwoSelections<P, T>) -> bool {
    &&& query.test.is_steady && query.first.is_steady
    &&& new == (Built::Select { test: BuiltTest::Then(query.first.expr, query.test.expr), input: query.input })
}

/// Lean `Rule.swapSelections`.
pub open spec fn swapped<P, T>(new: Built<P, T, (), ()>, query: TwoSelections<P, T>) -> bool {
    match new {
        Built::Stack(sel) => {
            &&& query.test.is_steady && query.first.is_steady && query.test.total
            &&& over(sel, query.input, seq![query.test.expr, query.first.expr])
        },
        _ => false,
    }
}

/// Lean `Rule.selectBelowProject`.
pub open spec fn selected_below_projection<P, T>(new: Built<P, T, (), ()>, query: SelectProject<P, T>) -> bool {
    &&& query.is_steady && query.is_copying
    &&& query.below matches Some(below)
    &&& new == (Built::OverSelect { node: query.projection, input: query.input, below, above: None })
}

/// Lean `Rule.restrictBelowProject`.
pub open spec fn restricted_below_projection<P, T>(new: Built<P, T, (), ()>, query: RestrictProject<P, T>) -> bool {
    &&& query.test.is_steady && query.is_copying
    &&& query.weaker matches Some(weaker)
    &&& weaker.total
    &&& new == (Built::OverSelect { node: query.projection, input: query.input, below: weaker.expr, above: Some(query.test.expr) })
}

/// Lean `Failures.Step.selectBelowExpand` or `selectBelowOuterExpand` when each parent has an output.
pub open spec fn selected_below_expansion<P, T>(new: Built<P, T, (), ()>, query: SelectExpand<P, T>) -> bool {
    &&& query.test.is_steady && query.test.binds_left && (query.test.total || query.outer)
    &&& new == (Built::OverSelect { node: query.expansion, input: query.input, below: query.test.expr, above: None })
}

/// Lean `Rule.sliceBelowProject`.
pub open spec fn sliced_below_projection<P, B>(new: Built<P, (), (), B>, query: SliceProject<P, B>) -> bool {
    &&& query.is_copying
    &&& new == (Built::OverSlice { node: query.projection, input: query.input, offset: query.offset, fetch: query.fetch })
}

/// Lean `Rule.fuseSlices`, whose premise is `Semantics.boundsFuse`.
pub open spec fn sliced_once<P, O, B>(new: Built<P, (), O, B>, query: FuseBounds<P, O, B>) -> bool {
    &&& query.inner_fetch is None && !(query.offset is Some && query.inner_offset is Some)
    &&& new == (Built::Page {
        order: OutputOrder::Given(query.order),
        offset: if query.offset is Some { query.offset } else { query.inner_offset },
        fetch: query.fetch,
        input: query.input,
    })
}

/// Lean `Rule.fuseProjects`.
pub open spec fn projected_once<P>(new: Built<P, (), (), ()>, query: FuseProjections<P>) -> bool {
    &&& query.keeps_draws
    &&& query.composed matches Some(plan)
    &&& new == Built::Keep(plan)
}

/// Lean `Rule.selectMembership`.
pub open spec fn selected_members<P, T>(new: Built<P, T, (), ()>, query: SelectMembership<P, T>) -> bool {
    &&& query.is_steady
    &&& query.member matches Some(member)
    &&& member.total
    &&& new == (Built::WithTrueMark { mark: query.marked, input: query.input, member: member.expr })
}

pub open spec fn scan_entries_of<T>(tests: Seq<ScanTest<T>>) -> Seq<ScanEntry<T>> {
    tests.map_values(|t: ScanTest<T>| ScanEntry { test: BuiltTest::Given(t.expr), total: t.total, column: t.column })
}

/// `new` is `old` with `test` added, or joined to the `joined`-th test where neither can fail.
pub open spec fn scan_gains<T>(
    new: Seq<ScanEntry<T>>, old: Seq<ScanTest<T>>, test: T, test_total: bool, test_column: Option<usize>, joined: Option<int>,
) -> bool {
    match joined {
        Some(at) => 0 <= at < old.len() && test_total && old[at].total
            && new == scan_entries_of(old).update(at, ScanEntry {
                test: BuiltTest::Both(test, old[at].expr),
                total: true,
                column: old[at].column,
            }),
        None => new == scan_entries_of(old).push(ScanEntry {
            test: BuiltTest::Given(test),
            total: test_total,
            column: test_column,
        }),
    }
}

/// `test` is already a conjunct of one of the scan's tests, or the scan gains it, with those that can fail kept in their order.
pub open spec fn selected_in_scan<P, T>(new: Built<P, T, (), ()>, query: SelectScan<P, T>, joined: Option<int>) -> bool {
    &&& query.is_steady && query.test_reads_one
    &&& {
        ||| (new == Built::Keep(query.scan) && exists|at: int| 0 <= at < query.tests@.len() && (#[trigger] query.tests@[at]).holds_test)
        ||| match new {
            Built::Scan { node, tests } => exists|grown: Seq<ScanEntry<T>>| {
                &&& node == query.scan
                &&& #[trigger] scan_gains(grown, query.tests@, query.test, query.test_total, query.test_column, joined)
                &&& tests@.to_multiset() == grown.to_multiset()
                &&& can_fail(tests@) == can_fail(grown)
            },
            _ => false,
        }
    }
}

/// Lean `Rule.restateCondition`: a condition with stages as conjuncts.
pub open spec fn condition_restated<P, T>(new: Built<P, T, (), ()>, query: RestateCondition<P, T>) -> bool {
    &&& query.is_steady
    &&& query.restated matches Some(on)
    &&& new == (Built::Under { node: query.node, on })
}

proof fn exprs_of_permutation<T>(a: Seq<TestInfo<T>>, b: Seq<TestInfo<T>>)
    requires a.to_multiset() == b.to_multiset(),
    ensures exprs_of(a).to_multiset() == exprs_of(b).to_multiset(),
    decreases a.len(),
{
    broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};
    vstd::seq_lib::to_multiset_len(a);
    vstd::seq_lib::to_multiset_len(b);
    if a.len() == 0 {
        assert(b.len() == 0);
        assert(exprs_of(a) =~= Seq::<T>::empty());
        assert(exprs_of(b) =~= Seq::<T>::empty());
    } else {
        let last = a.last();
        assert(a.to_multiset().count(last) > 0);
        assert(b.to_multiset().count(last) > 0);
        assert(b.contains(last));
        let idx = choose|idx: int| 0 <= idx < b.len() && b[idx] == last;
        let a_init = a.drop_last();
        let b_rem = b.remove(idx);
        assert(a =~= a_init.push(last));
        assert(a.to_multiset() =~= a_init.to_multiset().insert(last));
        assert(b.to_multiset() =~= b_rem.to_multiset().insert(last));
        assert forall|e: TestInfo<T>| a_init.to_multiset().count(e) == b_rem.to_multiset().count(e) by {
            assert(a.to_multiset().count(e) == b.to_multiset().count(e));
        }
        assert(a_init.to_multiset() =~= b_rem.to_multiset());
        exprs_of_permutation(a_init, b_rem);
        assert(exprs_of(a) =~= exprs_of(a_init).push(last.expr));
        assert(exprs_of(b).remove(idx) =~= exprs_of(b_rem));
        assert(exprs_of(b)[idx] == last.expr);
        assert(exprs_of(b).to_multiset() =~= exprs_of(b_rem).to_multiset().insert(last.expr));
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out ==> steady_condition(*on)))]
fn is_steady<T>(on: &Option<TestInfo<T>>) -> bool {
    match on {
        Some(on) => on.is_steady,
        None => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match on { Some(o) => Some(BuiltTest::Given(o.expr)), None => None },
))]
fn same_condition<T>(on: Option<TestInfo<T>>) -> Option<BuiltTest<T>> {
    match on {
        Some(on) => Some(BuiltTest::Given(on.expr)),
        None => None,
    }
}

/// The selection of a side of a join: the test reads this side alone, and the join never extends it with NULL.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(plan) ==> selected_below_join(plan, query, true) || selected_below_join(plan, query, false),
))]
pub fn select_below_join<P, T>(query: SelectJoin<P, T>) -> Option<Built<P, T, (), ()>> {
    if !query.test.is_steady || !is_steady(&query.on) { return None; }
    let leaves_out = !matches!(query.kind, JoinKind::Left | JoinKind::Right | JoinKind::Full | JoinKind::Single);
    if !moves_below(!query.test.total, leaves_out) { return None; }
    if query.test.binds_left && join_push::selection_moves(query.kind, true) {
        let mut left_tests = Vec::new();
        left_tests.push(query.test.expr);
        let plan = Built::Join {
            kind: query.kind,
            on: same_condition(query.on),
            left: Selected { input: query.left, tests: left_tests },
            right: Selected { input: query.right, tests: Vec::new() },
        };
        #[cfg(verus_keep_ghost)]
        proof! { assert(selected_below_join(plan, query, true)); }
        return Some(plan);
    }
    if query.test.binds_right && join_push::selection_moves(query.kind, false) {
        let mut right_tests = Vec::new();
        right_tests.push(query.test.expr);
        let plan = Built::Join {
            kind: query.kind,
            on: same_condition(query.on),
            left: Selected { input: query.left, tests: Vec::new() },
            right: Selected { input: query.right, tests: right_tests },
        };
        #[cfg(verus_keep_ghost)]
        proof! { assert(selected_below_join(plan, query, false)); }
        return Some(plan);
    }
    None
}

/// A selection over the pairs of an inner join in its condition, which would be asked for the pairs that it leaves out.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(plan) ==> selected_into_condition(plan, query),
))]
pub fn select_into_condition<P, T>(query: SelectJoin<P, T>) -> Option<Built<P, T, (), ()>> {
    if !matches!(query.kind, JoinKind::Inner | JoinKind::Cross) { return None; }
    if !query.test.is_steady || !is_steady(&query.on) || !query.test.binds_input { return None; }
    if !moves_below(!query.test.total, query.on.is_some()) { return None; }
    let condition = match query.on {
        Some(on) => BuiltTest::Both(on.expr, query.test.expr),
        None => BuiltTest::Given(query.test.expr),
    };
    Some(Built::Join {
        kind: JoinKind::Inner,
        on: Some(condition),
        left: Selected { input: query.left, tests: Vec::new() },
        right: Selected { input: query.right, tests: Vec::new() },
    })
}

/// Where a conjunct of the condition of a join goes. One that can fail stays, because the other side can have no row at
/// all, and then no pair asks it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures conjunct_goes((out, *test), kind)))]
fn place_of_conjunct<T>(test: &TestInfo<T>, kind: JoinKind) -> Place {
    if !moves_below(!test.total, true) {
        Place::Above
    } else if join_push::condition_moves(kind, true) && test.binds_left {
        Place::Left
    } else if join_push::condition_moves(kind, false) && test.binds_right {
        Place::Right
    } else {
        Place::Above
    }
}

/// Each conjunct of a join's condition in the side that it alone reads, where the join does not keep that side whole.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(plan) ==> exists|tests: Seq<(Place, TestInfo<T>)>| #[trigger] condition_dealt_out(plan, query, tests),
))]
pub fn condition_below_join<P, T>(query: ConditionJoin<P, T>) -> Option<Built<P, T, (), ()>> {
    if !query.is_steady { return None; }
    let kind = query.kind;
    let mut atoms = query.own;
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost own = atoms@;
        let ghost further = query.further@;
    }
    if matches!(kind, JoinKind::Inner) && query.left_fixed && query.right_fixed {
        let mut extra = query.further;
        atoms.append(&mut extra);
    }
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all = atoms@;
        let ghost mut count: int = 0;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(all.take(own.len() as int) =~= own);
        assert(restates(all, kind, own, further));
        assert(all.skip(0) =~= all);
    }
    let mut tests: Vec<(Place, TestInfo<T>)> = Vec::new();
    let mut waiting = atoms.into_iter();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            0 <= count <= all.len(),
            IteratorSpec::remaining(&waiting) == all.skip(count),
            tests@.len() == count,
            forall|at: int| 0 <= at < count ==> (#[trigger] tests@[at]).1 == all[at],
            forall|at: int| 0 <= at < count ==> conjunct_goes(#[trigger] tests@[at], kind),
        ensures
            count == all.len(),
        decreases all.len() - count,
    ))]
    loop {
        let Some(test) = waiting.next() else { break };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(all.skip(count)[0] == all[count]);
            assert(test == all[count]);
            assert(all.skip(count).skip(1) =~= all.skip(count + 1));
        }
        let place = place_of_conjunct(&test, kind);
        tests.push((place, test));
        #[cfg(verus_keep_ghost)]
        proof! { count = count + 1; }
    }
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost dealt = tests@; }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(tests_of(dealt) =~= all);
        assert forall|at: int| 0 <= at < dealt.len() implies is_bound(#[trigger] dealt[at]) by {
            assert(conjunct_goes(dealt[at], kind));
        }
    }
    let Placed { left: new_left, right: new_right, above } = placed(query.left, query.right, tests);
    let condition = match one_stage(above) {
        Some(stage) => Some(BuiltTest::Stage(stage)),
        None => None,
    };
    let new_kind = if matches!(kind, JoinKind::Inner) && condition.is_none() { JoinKind::Cross } else { kind };
    let plan = Built::Join { kind: new_kind, on: condition, left: new_left, right: new_right };
    #[cfg(verus_keep_ghost)]
    proof! { assert(condition_dealt_out(plan, query, dealt)); }
    Some(plan)
}

/// A column compared with a constant below an inner join, and the same constant for each column of either side that the
/// condition makes equal to it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(plan) ==> exists|tests: Seq<(Place, TestInfo<T>)>| #[trigger] constants_dealt_out(plan, query, tests),
))]
pub fn select_constants_below_join<P, T>(query: SelectConstantsJoin<P, T>) -> Option<Built<P, T, (), ()>> {
    let Some(condition) = query.on else { return None };
    if !matches!(query.kind, JoinKind::Inner) || !query.test.is_steady || !condition.is_steady || !query.compares_constant {
        return None;
    }
    if !moves_below(!query.test.total, true) || !query.input_fixed { return None; }
    let place = if query.test.binds_left {
        Place::Left
    } else if query.test.binds_right {
        Place::Right
    } else {
        return None;
    };
    let mut tests: Vec<(Place, TestInfo<T>)> = Vec::new();
    tests.push((place, query.test));
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all = query.further@;
        let ghost mut count: int = 0;
    }
    let mut waiting = query.further.into_iter();
    #[cfg(verus_keep_ghost)]
    proof! { assert(all.skip(0) =~= all); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            0 <= count <= all.len(),
            IteratorSpec::remaining(&waiting) == all.skip(count),
            tests@.len() > 0 && tests@[0].1 == query.test,
            forall|at: int| 0 <= at < tests@.len() ==> constant_goes(#[trigger] tests@[at]),
            forall|at: int| 1 <= at < tests@.len() ==> all.contains((#[trigger] tests@[at]).1),
        ensures
            count == all.len(),
        decreases all.len() - count,
    ))]
    loop {
        let Some(one) = waiting.next() else { break };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(all.skip(count)[0] == all[count]);
            assert(one == all[count]);
            assert(all.skip(count).skip(1) =~= all.skip(count + 1));
        }
        if one.total {
            if one.binds_left {
                tests.push((Place::Left, one));
            } else if one.binds_right {
                tests.push((Place::Right, one));
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! { count = count + 1; }
    }
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost dealt = tests@; }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|at: int| 0 <= at < dealt.len() implies is_bound(#[trigger] dealt[at]) by {
            assert(constant_goes(dealt[at]));
        }
    }
    let Placed { left: new_left, right: new_right, above: _ } = placed(query.left, query.right, tests);
    let plan = Built::Join { kind: JoinKind::Inner, on: Some(BuiltTest::Given(condition.expr)), left: new_left, right: new_right };
    #[cfg(verus_keep_ghost)]
    proof! { assert(constants_dealt_out(plan, query, dealt)); }
    Some(plan)
}

/// The plan with the tests as one selection over it, so that a later rule finds all of them together.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.input == input,
        opt_stage(exprs_of(tests@), out.test),
))]
fn selected<P, T>(input: P, tests: Vec<TestInfo<T>>) -> OptionalSelection<P, T> {
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all = tests@;
        let ghost mut count: int = 0;
    }
    let mut exprs: Vec<T> = Vec::new();
    let mut waiting = tests.into_iter();
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(all.skip(0) =~= all);
        assert(exprs@ =~= exprs_of(all.take(0)));
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            0 <= count <= all.len(),
            IteratorSpec::remaining(&waiting) == all.skip(count),
            exprs@ == exprs_of(all.take(count)),
        ensures
            count == all.len(),
        decreases all.len() - count,
    ))]
    loop {
        let Some(test) = waiting.next() else { break };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(all.skip(count)[0] == all[count]);
            assert(test == all[count]);
            assert(all.skip(count).skip(1) =~= all.skip(count + 1));
        }
        exprs.push(test.expr);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(all.take(count + 1) =~= all.take(count).push(all[count]));
            assert(exprs@ =~= exprs_of(all.take(count + 1)));
            count = count + 1;
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(all.take(all.len() as int) =~= all); }
    match one_stage(exprs) {
        Some(stage) => OptionalSelection { input, test: Some(stage) },
        None => OptionalSelection { input, test: None },
    }
}

/// The conjuncts over an apply or a mark that read only the input or only the dependent rows, in them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(plan) ==> exists|tests: Seq<(Place, TestInfo<T>)>|
            #[trigger] selected_beneath_apply(plan, query, tests),
))]
pub fn select_beneath_apply<P, T>(query: SelectApply<P, T>) -> Option<Built<P, T, (), ()>> {
    let target = query.target;
    let (of_input, of_dependent, drops) = match target {
        ApplyTarget::Apply(kind) => (
            apply_push::selection_moves(kind, true),
            apply_push::selection_moves(kind, false),
            matches!(kind, ApplyKind::Inner | ApplyKind::Semi | ApplyKind::Anti),
        ),
        ApplyTarget::Mark => (true, false, false),
    };
    let atoms = query.atoms;
    // All of them go to the input together, one that can fail too: it meets there the rows that it met above.
    let mut together = of_input && !drops;
    let mut seen = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            seen <= atoms@.len(),
            together ==> of_input && !drops,
            together ==> forall|at: int| 0 <= at < seen ==> (#[trigger] atoms@[at]).binds_left && atoms@[at].is_steady,
        decreases atoms@.len() - seen,
    ))]
    while seen < atoms.len() {
        if !atoms[seen].binds_left || !atoms[seen].is_steady { together = false; }
        seen += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all = atoms@;
        let ghost mut count: int = 0;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(all.skip(0) =~= all); }
    let mut moved = false;
    let mut tests: Vec<(Place, TestInfo<T>)> = Vec::new();
    let mut waiting = atoms.into_iter();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            0 <= count <= all.len(),
            IteratorSpec::remaining(&waiting) == all.skip(count),
            of_input ==> moves_beneath(target, true),
            of_dependent ==> moves_beneath(target, false),
            together ==> of_input && !drops_input(target),
            together ==> forall|at: int| 0 <= at < all.len() ==> (#[trigger] all[at]).binds_left && all[at].is_steady,
            tests@.len() == count,
            forall|at: int| 0 <= at < count ==> (#[trigger] tests@[at]).1 == all[at],
            forall|at: int| 0 <= at < count
                ==> conjunct_goes_beneath(#[trigger] tests@[at], target, together),
            together ==> forall|at: int| 0 <= at < count ==> (#[trigger] tests@[at]).0 is Left,
        ensures
            count == all.len(),
        decreases all.len() - count,
    ))]
    loop {
        let Some(one) = waiting.next() else { break };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(all.skip(count)[0] == all[count]);
            assert(one == all[count]);
            assert(all.skip(count).skip(1) =~= all.skip(count + 1));
        }
        let place = if together {
            Place::Left
        } else if !one.total || !one.is_steady {
            Place::Above
        } else if of_input && one.binds_left {
            Place::Left
        } else if of_dependent && one.binds_right {
            Place::Right
        } else {
            Place::Above
        };
        if !matches!(place, Place::Above) { moved = true; }
        tests.push((place, one));
        #[cfg(verus_keep_ghost)]
        proof! { count = count + 1; }
    }
    if !moved { return None; }
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost dealt = tests@;
        let ghost all_go = forall|at: int| 0 <= at < dealt.len() ==> (#[trigger] dealt[at]).0 is Left;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(tests_of(dealt) =~= all);
        assert(together ==> all_go);
        assert forall|at: int| 0 <= at < dealt.len()
            implies conjunct_goes_beneath(#[trigger] dealt[at], target, all_go) by {
            assert(conjunct_goes_beneath(dealt[at], target, together));
        }
        assert forall|at: int| 0 <= at < dealt.len() implies is_bound(#[trigger] dealt[at]) by {
            assert(conjunct_goes_beneath(dealt[at], target, together));
        }
        going_binds(dealt);
    }
    let Parted { left, right, above } = parted(tests);
    #[cfg(verus_keep_ghost)]
    proof! {
        if left@.len() > 0 { together_binds(left@, Side::Left); }
        if right@.len() > 0 { together_binds(right@, Side::Right); }
    }
    let new_input = selected(query.input, left);
    let new_dependent = selected(query.dependent, right);
    let above_sel = selected((), above);
    let plan = Built::OverBoth { node: query.applied, input: new_input, dependent: new_dependent, above: above_sel.test };
    #[cfg(verus_keep_ghost)]
    proof! { assert(selected_beneath_apply(plan, query, dealt)); }
    Some(plan)
}

/// A test that every row passes is no test, and one that no row passes leaves nothing of rows that cannot fail.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out matches Some(plan) ==> selected_by_constant(plan, query)))]
pub fn select_constant<P>(query: SelectConstant<P>) -> Option<Built<P, (), (), ()>> {
    match query.passes {
        Some(true) => Some(Built::Keep(query.input)),
        Some(false) => if query.is_rows && query.rows_known {
            Some(if query.rows_none { Built::Keep(query.input) } else { Built::Empty { of: query.input } })
        } else {
            None
        },
        None => None,
    }
}

/// A conjunction, with what follows from it, as a stack of selections, the cheapest lowest. Those that can fail stay one
/// selection above the others: a row for which one of them is false must not fail for another one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        all_bind_side(query.total@, Side::Left),
        all_bind_side(query.consequences@, Side::Left),
    ensures
        out matches Some(plan) ==> exists|further: Seq<TestInfo<T>>, stack: Seq<T>|
            #[trigger] split_as(plan, query, further, stack),
))]
pub fn split_selection<P, T>(query: SplitSelection<P, T>) -> Option<Built<P, T, (), ()>> {
    if !query.is_steady || query.conjunct_count < 2 { return None; }
    let mut lower = query.total;
    if lower.is_empty() { return None; }
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost total = lower@; }
    let mut certain: Vec<TestInfo<T>> = Vec::new();
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all = query.consequences@;
        let ghost mut count: int = 0;
    }
    let mut waiting = query.consequences.into_iter();
    #[cfg(verus_keep_ghost)]
    proof! { assert(all.skip(0) =~= all); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            0 <= count <= all.len(),
            IteratorSpec::remaining(&waiting) == all.skip(count),
            all_bind_side(all, Side::Left),
            all_bind_side(certain@, Side::Left),
            forall|at: int| 0 <= at < certain@.len() ==> all.contains(#[trigger] certain@[at]) && certain@[at].total,
        ensures
            count == all.len(),
        decreases all.len() - count,
    ))]
    loop {
        let Some(one) = waiting.next() else { break };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(all.skip(count)[0] == all[count]);
            assert(one == all[count]);
            assert(all.skip(count).skip(1) =~= all.skip(count + 1));
        }
        if one.total { certain.push(one); }
        #[cfg(verus_keep_ghost)]
        proof! { count = count + 1; }
    }
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost further = certain@;
        let ghost every = total + further;
    }
    lower.append(&mut certain);
    #[cfg(verus_keep_ghost)]
    proof! { assert(lower@ =~= every); }
    let sorted = cheapest_first(lower);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|at: int| 0 <= at < sorted@.len() implies binds_side(#[trigger] sorted@[at], Side::Left) by {
            assert(every.contains(sorted@[at]));
            let from = choose|from: int| 0 <= from < every.len() && every[from] == sorted@[at];
            if from < total.len() { assert(every[from] == total[from]); } else { assert(every[from] == further[from - total.len()]); }
        }
        exprs_of_permutation(sorted@, every);
    }
    let mut sel = stacked(query.input, sorted, Side::Left);
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost sorted_exprs = sel.tests@; }
    if let Some(partial) = query.partial { sel.tests.push(partial); }
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost stack = sel.tests@; }
    #[cfg(verus_keep_ghost)]
    proof! {
        if query.partial is Some { assert(stack.drop_last() =~= sorted_exprs); } else { assert(stack =~= sorted_exprs); }
    }
    let plan = Built::Stack(sel);
    #[cfg(verus_keep_ghost)]
    proof! { assert(split_as(plan, query, further, stack)); }
    Some(plan)
}

/// Two selections as one, which asks the upper test for the rows that pass the lower one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out matches Some(plan) ==> merged(plan, query)))]
pub fn merge_selections<P, T>(query: TwoSelections<P, T>) -> Option<Built<P, T, (), ()>> {
    if !query.test.is_steady || !query.first.is_steady { return None; }
    Some(Built::Select { test: BuiltTest::Then(query.first.expr, query.test.expr), input: query.input })
}

/// The upper selection below the lower one, where it then runs on rows that the lower one leaves out.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out matches Some(plan) ==> swapped(plan, query)))]
pub fn swap_selections<P, T>(query: TwoSelections<P, T>) -> Option<Built<P, T, (), ()>> {
    if !query.test.is_steady || !query.first.is_steady || !moves_below(!query.test.total, true) { return None; }
    let mut tests = Vec::new();
    tests.push(query.test.expr);
    tests.push(query.first.expr);
    let plan = Built::Stack(Selected { input: query.input, tests });
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(tests@ =~= seq![query.test.expr, query.first.expr]);
        assert(swapped(plan, query));
    }
    Some(plan)
}

/// A selection below a projection that copies each column that it reads. No other output may fail for a row that the
/// selection leaves out.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out matches Some(plan) ==> selected_below_projection(plan, query)))]
pub fn select_below_projection<P, T>(query: SelectProject<P, T>) -> Option<Built<P, T, (), ()>> {
    if !query.is_steady || !query.is_copying { return None; }
    let Some(below) = query.below else { return None };
    Some(Built::OverSelect { node: query.projection, input: query.input, below, above: None })
}

/// A selection over a projection that shows a backfill, with a weaker one on the stored cells below the projection.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out matches Some(plan) ==> restricted_below_projection(plan, query)))]
pub fn restrict_below_projection<P, T>(query: RestrictProject<P, T>) -> Option<Built<P, T, (), ()>> {
    if !query.test.is_steady || !query.is_copying { return None; }
    let Some(weaker) = query.weaker else { return None };
    // It also reads stored cells that the projection does not show.
    if !weaker.total { return None; }
    Some(Built::OverSelect { node: query.projection, input: query.input, below: weaker.expr, above: Some(query.test.expr) })
}

/// A selection on the row that is expanded. Without `outer`, a row whose list has no element is left out.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (query.test.is_steady && query.test.binds_left && (query.test.total || query.outer)),
    out matches Some(plan) ==> selected_below_expansion(plan, query),
))]
pub fn select_below_unnest<P, T>(query: SelectExpand<P, T>) -> Option<Built<P, T, (), ()>> {
    if !query.test.is_steady || !query.test.binds_left || !moves_below(!query.test.total, !query.outer) { return None; }
    Some(Built::OverSelect { node: query.expansion, input: query.input, below: query.test.expr, above: None })
}

/// A bound below a projection that copies: a computed output can fail for a row that OFFSET leaves out.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out matches Some(plan) ==> sliced_below_projection(plan, query)))]
pub fn bound_below_projection<P, B>(query: SliceProject<P, B>) -> Option<Built<P, (), (), B>> {
    if !query.is_copying { return None; }
    Some(Built::OverSlice { node: query.projection, input: query.input, offset: query.offset, fetch: query.fetch })
}

/// A bound over a bounded sort as one bounded sort.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out matches Some(plan) ==> sliced_once(plan, query)))]
pub fn fuse_bounds<P, O, B>(query: FuseBounds<P, O, B>) -> Option<Built<P, (), O, B>> {
    let page = Page { input: query.input, order_by: query.order, offset: query.inner_offset, fetch: query.inner_fetch };
    let Some(page) = one_page(query.offset, query.fetch, page) else { return None };
    Some(Built::Page { order: OutputOrder::Given(page.order_by), offset: page.offset, fetch: page.fetch, input: page.input })
}

/// A sort in the form that holds a bound: Lean `Rule.sliceNothing`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (Built::Page { order: OutputOrder::Given(query.order), offset: None, fetch: None, input: query.input }),
))]
pub fn sort_with_no_bound<P, O>(query: SortOnly<P, O>) -> Built<P, (), O, ()> {
    Built::Page { order: OutputOrder::Given(query.order), offset: None, fetch: None, input: query.input }
}

/// A bound in the form that holds a sort, which names no key.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (Built::Page { order: OutputOrder::None, offset: query.offset, fetch: query.fetch, input: query.input }),
))]
pub fn bound_with_no_sort<P, B>(query: SliceOnly<P, B>) -> Built<P, (), (), B> {
    Built::Page { order: OutputOrder::None, offset: query.offset, fetch: query.fetch, input: query.input }
}

/// A test on one column of a scan, among the tests of the scan.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(plan) ==> exists|joined: Option<int>| #[trigger] selected_in_scan(plan, query, joined),
))]
pub fn select_in_scan<P, T>(query: SelectScan<P, T>) -> Option<Built<P, T, (), ()>> {
    if !query.is_steady || !query.test_reads_one { return None; }
    let certain = query.test_total;
    let mut grown: Vec<ScanEntry<T>> = Vec::new();
    let mut joined = false;
    let mut test_opt = Some(query.test);
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all = query.tests@;
        let ghost cand = query.test;
        let ghost mut place: Option<int> = None;
        let ghost mut count: int = 0;
    }
    let mut waiting = query.tests.into_iter();
    #[cfg(verus_keep_ghost)]
    proof! { assert(all.skip(0) =~= all); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            query.is_steady,
            query.test_reads_one,
            all == query.tests@,
            0 <= count <= all.len(),
            IteratorSpec::remaining(&waiting) == all.skip(count),
            grown@.len() == count,
            certain == query.test_total,
            joined == (place is Some),
            joined ==> test_opt is None,
            !joined ==> test_opt == Some(cand),
            place matches Some(place) ==> 0 <= place < count && query.test_total && all[place].total,
            forall|k: int| 0 <= k < count ==> #[trigger] grown@[k] ==
                if place == Some(k) {
                    ScanEntry { test: BuiltTest::Both(cand, all[k].expr), total: true, column: all[k].column }
                } else {
                    ScanEntry { test: BuiltTest::Given(all[k].expr), total: all[k].total, column: all[k].column }
                },
        ensures
            count == all.len(),
        decreases all.len() - count,
    ))]
    loop {
        let Some(one) = waiting.next() else { break };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(all.skip(count)[0] == all[count]);
            assert(one == all[count]);
            assert(all.skip(count).skip(1) =~= all.skip(count + 1));
        }
        if one.same_columns && one.holds_test {
            let plan = Built::Keep(query.scan);
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(query.tests@[count].holds_test);
                assert(selected_in_scan(plan, query, None));
            }
            return Some(plan);
        }
        if !joined && certain && one.same_columns && one.total {
            match test_opt.take() {
                Some(test) => {
                    grown.push(ScanEntry { test: BuiltTest::Both(test, one.expr), total: true, column: one.column });
                    joined = true;
                    #[cfg(verus_keep_ghost)]
                    proof! { place = Some(count); }
                }
                None => {
                    #[cfg(verus_keep_ghost)]
                    proof! { assert(false); }
                }
            }
        } else {
            grown.push(ScanEntry { test: BuiltTest::Given(one.expr), total: one.total, column: one.column });
        }
        #[cfg(verus_keep_ghost)]
        proof! { count = count + 1; }
    }
    if let Some(test) = test_opt {
        grown.push(ScanEntry { test: BuiltTest::Given(test), total: query.test_total, column: query.test_column });
    }
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost before_sort = grown@;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        match place {
            Some(at) => {
                assert(before_sort =~= scan_entries_of(all).update(at, ScanEntry {
                    test: BuiltTest::Both(cand, all[at].expr),
                    total: true,
                    column: all[at].column,
                }));
            }
            None => {
                assert(before_sort =~= scan_entries_of(all).push(ScanEntry {
                    test: BuiltTest::Given(cand),
                    total: query.test_total,
                    column: query.test_column,
                }));
            }
        }
        assert(scan_gains(before_sort, all, cand, query.test_total, query.test_column, place));
    }
    let ordered = by_column(grown);
    let plan = Built::Scan { node: query.scan, tests: ordered };
    #[cfg(verus_keep_ghost)]
    proof! { assert(selected_in_scan(plan, query, place)); }
    Some(plan)
}

/// The condition of a join or of a mark with its stages as conjuncts, so that a join finds its keys.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out matches Some(plan) ==> condition_restated(plan, query)))]
pub fn condition_by_conjuncts<P, T>(query: RestateCondition<P, T>) -> Option<Built<P, T, (), ()>> {
    // A test may stand in more than one conjunct, and a volatile one would answer each on its own.
    if !query.is_steady { return None; }
    let Some(condition) = query.restated else { return None };
    Some(Built::Under { node: query.node, on: condition })
}

/// A projection that only picks distinct outputs of a projection as one projection.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> query.keeps_draws && query.composed is Some,
        out matches Some(plan) ==> projected_once(plan, query),
))]
pub fn fuse_projections<P>(query: FuseProjections<P>) -> Option<Built<P, (), (), ()>> {
    if !query.keeps_draws { return None; }
    let Some(plan) = query.composed else { return None };
    Some(Built::Keep(plan))
}

/// A selection on the mark of a short list of constants as a test of the row alone.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out matches Some(plan) ==> selected_members(plan, query)))]
pub fn select_membership<P, T>(query: SelectMembership<P, T>) -> Option<Built<P, T, (), ()>> {
    if !query.is_steady { return None; }
    let Some(member) = query.member else { return None };
    // It is asked for each row, also where the list has none to compare.
    if !member.total { return None; }
    Some(Built::WithTrueMark { mark: query.marked, input: query.input, member: member.expr })
}
