//! The join that an apply becomes, once its dependent plan is rows that read no parameter behind one condition.
//!
//! [`joined`] is the join of each kind of apply that emits no truth (Lean `Apply.joinAnswer`, `apply_is_join`), and
//! [`mark_joined`] that of a selection on a mark or on its negation (`selected_in_is_semi`, `selected_not_in_is_anti`).
//! [`marked`] is the mark of an `EXISTS` or an `IN` that stays a column (`exists_is_mark`, `in_is_mark`).
//! [`fits`] says which way of a rule is lawful for which kind of apply, and [`lifts_over`] over which operator of the
//! dependent plan a correlated selection may stand after it.
//! [`is_guarded`] says which computed columns stay NULL for a row without a match (`a_projection_leaves_an_outer_apply`), and
//! [`counted`] which rows an aggregate reads (`aggregate_apply_is_grouped_join`). Their contracts name the kind of the
//! join, its condition and its inputs. That the condition and the rows are those of the dependent plan is what
//! `rules::decorrelate::lift` owes. Verus area `apply_shapes` checks the code.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::{apply_push::ApplyKind, join_push::{self, JoinKind}};

/// A way in which a rule makes a join of an apply.
#[derive(Clone, Copy)]
pub enum Way {
    /// A list collected for each key, and then joined.
    Collection,
    /// An outer join under the apply whose kept side is one row.
    OneKeptRow,
    /// The selections of the dependent plan as the condition of the join.
    Condition,
    /// The elements of a list that the input holds.
    Elements,
    /// The groups of each input row.
    Groups,
    /// The one row of an aggregate without groups.
    Total,
    /// The one value of a scalar subquery.
    OneValue,
    /// A selection or a projection over the join of what is beneath it.
    Above,
    Present,
    Member,
}

/// An operator of the dependent plan, and where its input stands in it.
#[derive(Clone, Copy)]
pub enum Operator {
    Join { kind: JoinKind, left: bool },
    Mark,
    Expand,
    Group,
}

/// The join that an apply becomes.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct JoinPlan<P, T> {
    pub kind: JoinKind,
    pub on: Option<T>,
    pub left: P,
    pub right: P,
}

/// The condition of a join for a selection on a mark or its negation.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum MarkCondition<T> {
    /// The condition of the mark alone, when every candidate compares true.
    On(T),
    /// The comparison alone, when the mark has no condition.
    Comparison(T),
    /// The comparison negated with `unlessFalse` (`NOT (c IS FALSE)`), when the mark has no condition.
    NotFalse(T),
    /// The comparison behind the mark's condition (`on` then `comparison`).
    BehindComparison(T, T),
    /// `unlessFalse(comparison)` behind the mark's condition (`on` then `NOT (comparison IS FALSE)`).
    BehindNotFalse(T, T),
}

/// What a mark compares for each candidate.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum MarkComparison<T> {
    Given(T),
    /// True for every candidate.
    Always,
}

/// The mark that an `EXISTS` or `IN` apply becomes.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct MarkPlan<P, T, C> {
    pub input: P,
    pub dependent: P,
    pub on: Option<T>,
    pub comparison: MarkComparison<T>,
    pub column: C,
}

/// The filter over the join rows that an aggregate counts.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum CountFilter<T> {
    Matched(T),
    Both(T, T),
}

#[cfg(verus_keep_ghost)]
verus! {

/// The kinds of apply for which a way gives the rows of the apply. An aggregate without groups gives one row for each
/// input row, so its ways serve each kind that emits rows (Lean `Apply.aggregates`), and the condition serves each kind that
/// is a join (`Apply.joins`). What stands over a join is asked for no row of an outer apply that has no match.
pub open spec fn fitting(way: Way, kind: ApplyKind) -> bool {
    match way {
        Way::Collection | Way::Total => kind is Inner || kind is Left || kind is Single || kind is Scalar,
        Way::Condition => kind is Inner || kind is Left || kind is Single || kind is Semi || kind is Anti,
        Way::Elements => kind is Inner || kind is Left,
        Way::OneKeptRow | Way::Groups | Way::Above => kind is Inner,
        Way::OneValue => kind is Scalar,
        Way::Present => kind is Exists,
        Way::Member => kind is Mark,
    }
}

/// Whether a selection on the input of the operator gives the same rows above the operator. It does on the side that a join
/// keeps, and on no side that a join extends. A semi or an anti join shows no right row. A single join can refuse a second
/// row, which the selection would have left out.
pub open spec fn commutes(over: Operator) -> bool {
    match over {
        Operator::Join { kind, left } => !join_push::null_extended(join_push::preserved_of(kind), left)
            && !(kind is Single) && (left || !(kind is Semi || kind is Anti)),
        _ => true,
    }
}

/// The kind of the join that an apply becomes, with a condition or without one. An apply that emits a truth, or that pulls
/// its rows into one value, is none.
pub open spec fn join_of(kind: ApplyKind, conditional: bool) -> Option<JoinKind> {
    match kind {
        ApplyKind::Inner => Some(if conditional { JoinKind::Inner } else { JoinKind::Cross }),
        ApplyKind::Left => Some(JoinKind::Left),
        ApplyKind::Single => Some(JoinKind::Single),
        // It refuses a second row as a single join does.
        ApplyKind::Scalar => Some(JoinKind::Single),
        ApplyKind::Semi => Some(JoinKind::Semi),
        ApplyKind::Anti => Some(JoinKind::Anti),
        _ => None,
    }
}

/// The condition of the join for a selection on a mark: a candidate counts for the mark where its comparison is true, and
/// against the negation where it is not false. `None` is a comparison that is true for every candidate.
pub open spec fn mark_condition<T>(negated: bool, on: Option<T>, comparison: Option<T>) -> Option<MarkCondition<T>> {
    match (on, comparison) {
        (None, None) => None,
        (Some(on), None) => Some(MarkCondition::On(on)),
        (None, Some(comparison)) => Some(if negated { MarkCondition::NotFalse(comparison) } else { MarkCondition::Comparison(comparison) }),
        (Some(on), Some(comparison)) => Some(if negated { MarkCondition::BehindNotFalse(on, comparison) } else { MarkCondition::BehindComparison(on, comparison) }),
    }
}

} // verus!

/// The apply of `kind` over `dependent` behind `on` as a join, or none for a kind that is no join.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None ==> join_of(kind, on is Some) is None,
        out matches Some(plan) ==> join_of(kind, on is Some) is Some
            && plan == (JoinPlan { kind: join_of(kind, on is Some)->0, on, left: input, right: dependent }),
))]
pub fn joined<P, T>(kind: ApplyKind, input: P, dependent: P, on: Option<T>) -> Option<JoinPlan<P, T>> {
    let kind = match kind {
        ApplyKind::Inner => if on.is_some() { JoinKind::Inner } else { JoinKind::Cross },
        ApplyKind::Left => JoinKind::Left,
        ApplyKind::Single | ApplyKind::Scalar => JoinKind::Single,
        ApplyKind::Semi => JoinKind::Semi,
        ApplyKind::Anti => JoinKind::Anti,
        _ => return None,
    };
    Some(JoinPlan { kind, on, left: input, right: dependent })
}

/// A selection on the mark of `comparison` among the rows of `dependent` that `on` accepts, or with `negated` on its
/// negation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (JoinPlan {
            kind: if negated { JoinKind::Anti } else { JoinKind::Semi },
            on: mark_condition(negated, on, comparison),
            left: input,
            right: dependent,
        }),
))]
pub fn mark_joined<P, T>(
    negated: bool, input: P, dependent: P, on: Option<T>, comparison: Option<T>,
) -> JoinPlan<P, MarkCondition<T>> {
    let condition = match (on, comparison) {
        (None, None) => None,
        (Some(on), None) => Some(MarkCondition::On(on)),
        (None, Some(comparison)) => Some(if negated { MarkCondition::NotFalse(comparison) } else { MarkCondition::Comparison(comparison) }),
        (Some(on), Some(comparison)) => Some(if negated { MarkCondition::BehindNotFalse(on, comparison) } else { MarkCondition::BehindComparison(on, comparison) }),
    };
    JoinPlan { kind: join_push::of_mark(negated), on: condition, left: input, right: dependent }
}

/// The mark of each input row, among the rows of `dependent` that `on` accepts. Without a comparison it says whether there is
/// one. The condition is not part of the comparison: a candidate that it leaves unknown is none, and makes no mark unknown.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (MarkPlan {
            input,
            dependent,
            on,
            comparison: match comparison { Some(comparison) => MarkComparison::Given(comparison), None => MarkComparison::Always },
            column,
        }),
))]
pub fn marked<P, T, C>(
    input: P, dependent: P, on: Option<T>, comparison: Option<T>, column: C,
) -> MarkPlan<P, T, C> {
    let comparison = match comparison {
        Some(comparison) => MarkComparison::Given(comparison),
        None => MarkComparison::Always,
    };
    MarkPlan { input, dependent, on, comparison, column }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == fitting(way, kind)))]
pub fn fits(way: Way, kind: ApplyKind) -> bool {
    match way {
        Way::Collection | Way::Total => matches!(kind, ApplyKind::Inner | ApplyKind::Left | ApplyKind::Single | ApplyKind::Scalar),
        Way::Condition => matches!(kind, ApplyKind::Inner | ApplyKind::Left | ApplyKind::Single | ApplyKind::Semi | ApplyKind::Anti),
        Way::Elements => matches!(kind, ApplyKind::Inner | ApplyKind::Left),
        Way::OneKeptRow | Way::Groups | Way::Above => matches!(kind, ApplyKind::Inner),
        Way::OneValue => matches!(kind, ApplyKind::Scalar),
        Way::Present => matches!(kind, ApplyKind::Exists),
        Way::Member => matches!(kind, ApplyKind::Mark),
    }
}

/// Whether the correlated selections on an input of the operator may stand over it. With `more_rows` the operator then meets
/// rows that they left out, so it must fail for none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (commutes(over) && (more_rows ==> never_fails)),
))]
pub fn lifts_over(over: Operator, more_rows: bool, never_fails: bool) -> bool {
    let commutes = match over {
        Operator::Join { kind: JoinKind::Semi | JoinKind::Anti, left } => left,
        Operator::Join { kind: JoinKind::Single, .. } => false,
        Operator::Join { kind, left } => join_push::selection_moves(kind, left),
        Operator::Mark | Operator::Expand | Operator::Group => true,
    };
    commutes && (never_fails || !more_rows)
}

/// The keys of the groups of an apply over grouped rows: the input's columns, the number of the input row, and the groups
/// of the dependent plan. The number keeps the groups of two equal input rows apart.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == carried@.push(number) + own@))]
pub fn group_keys<T>(carried: Vec<T>, number: T, own: Vec<T>) -> Vec<T> {
    let mut keys = carried;
    let mut own = own;
    keys.push(number);
    keys.append(&mut own);
    keys
}

/// Whether a computed column of the dependent plan is asked for a match first. A join that keeps its input rows gives one
/// NULLs in the place of the dependent row. A copy of a dependent column is then NULL by itself, and any other value is not.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (keeps_input && !copies_dependent)))]
pub fn is_guarded(keeps_input: bool, copies_dependent: bool) -> bool { keeps_input && !copies_dependent }

/// The rows that an aggregate over the join counts: those with a match that its own filter keeps. Without `matched` a
/// `COUNT(*)` counts an input row that has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == match filter { Some(filter) => CountFilter::Both(matched, filter), None => CountFilter::Matched(matched) },
))]
pub fn counted<T>(matched: T, filter: Option<T>) -> CountFilter<T> {
    match filter {
        Some(filter) => CountFilter::Both(matched, filter),
        None => CountFilter::Matched(matched),
    }
}
