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

use crate::{apply_push::ApplyKind, join_push::{self, JoinKind}, plan_shape::{Parts, Plans}, test_stages::Written};
#[cfg(verus_keep_ghost)]
use crate::{plan_shape::{Shape, Shaped}, test_stages::Conditions};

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

/// A plan whose marks have a column.
pub trait Columned: Parts {
    type Column;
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

pub trait Marked: Shaped + Columned {
    /// What a mark compares for each candidate.
    spec fn comparison(&self) -> Self::Test;

    spec fn column(&self) -> Self::Column;

    /// The comparison that is true for every candidate.
    spec fn yes() -> Self::Test;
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
pub open spec fn mark_condition<T: Candidates>(negated: bool, on: Option<T>, comparison: Option<T>) -> Option<T> {
    match comparison {
        None => on,
        Some(comparison) => {
            let test = if negated { T::not_false(comparison) } else { comparison };
            Some(match on { Some(on) => T::then(on, test), None => test })
        },
    }
}

pub trait Candidates: Conditions {
    /// Whether the comparison is not false (Lean `unlessFalse`).
    spec fn not_false(comparison: Self) -> Self;
}

} // verus!

#[cfg(not(verus_keep_ghost))]
pub trait Marked: Columned {}
#[cfg(not(verus_keep_ghost))]
impl<P: Columned> Marked for P {}

pub trait Marks: Plans + Marked {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == Self::yes()))]
    fn always() -> Self::Test;

    /// The mark of `comparison` among the rows of `dependent` that `on` accepts. No parameter of `dependent` is bound.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out matches Ok(plan) ==> plan.shape() == (Shape::Mark { input, dependent, on })
                && plan.comparison() == comparison && plan.column() == *column,
    ))]
    fn mark(input: Self, dependent: Self, on: Option<Self::Test>, comparison: Self::Test, column: &Self::Column) -> Result<Self, Self::Failure>;
}

#[cfg(not(verus_keep_ghost))]
pub trait Candidates {}
#[cfg(not(verus_keep_ghost))]
impl<T> Candidates for T {}

pub trait Compares: Written + Candidates {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == Self::not_false(self)))]
    fn unless_false(self) -> Self;
}

/// The apply of `kind` over `dependent` behind `on` as a join, or none for a kind that is no join.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Ok(None) ==> join_of(kind, on is Some) is None,
        out matches Ok(Some(plan)) ==> join_of(kind, on is Some) is Some
            && plan.shape() == (Shape::Join { kind: join_of(kind, on is Some)->0, on, left: input, right: dependent }),
))]
pub fn joined<P: Plans>(kind: ApplyKind, input: P, dependent: P, on: Option<P::Test>) -> Result<Option<P>, P::Failure> {
    let kind = match kind {
        ApplyKind::Inner => if on.is_some() { JoinKind::Inner } else { JoinKind::Cross },
        ApplyKind::Left => JoinKind::Left,
        ApplyKind::Single | ApplyKind::Scalar => JoinKind::Single,
        ApplyKind::Semi => JoinKind::Semi,
        ApplyKind::Anti => JoinKind::Anti,
        _ => return Ok(None),
    };
    Ok(Some(P::join(kind, on, input, dependent)?))
}

/// A selection on the mark of `comparison` among the rows of `dependent` that `on` accepts, or with `negated` on its
/// negation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Ok(plan) ==> plan.shape() == (Shape::Join {
            kind: if negated { JoinKind::Anti } else { JoinKind::Semi },
            on: mark_condition(negated, on, comparison),
            left: input,
            right: dependent,
        }),
))]
pub fn mark_joined<P: Plans>(
    negated: bool, input: P, dependent: P, on: Option<P::Test>, comparison: Option<P::Test>,
) -> Result<P, P::Failure> where P::Test: Compares {
    let condition = match comparison {
        None => on,
        Some(comparison) => {
            let test = if negated { comparison.unless_false() } else { comparison };
            Some(match on {
                Some(on) => on.behind(test),
                None => test,
            })
        }
    };
    P::join(join_push::of_mark(negated), condition, input, dependent)
}

/// The mark of each input row, among the rows of `dependent` that `on` accepts. Without a comparison it says whether there is
/// one. The condition is not part of the comparison: a candidate that it leaves unknown is none, and makes no mark unknown.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Ok(plan) ==> plan.shape() == (Shape::Mark { input, dependent, on }) && plan.column() == *column
            && plan.comparison() == match comparison { Some(comparison) => comparison, None => P::yes() },
))]
pub fn marked<P: Marks>(
    input: P, dependent: P, on: Option<P::Test>, comparison: Option<P::Test>, column: &P::Column,
) -> Result<P, P::Failure> {
    let comparison = match comparison {
        Some(comparison) => comparison,
        None => P::always(),
    };
    P::mark(input, dependent, on, comparison, column)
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
        out == match filter { Some(filter) => T::both(matched, filter), None => matched },
))]
pub fn counted<T: Written>(matched: T, filter: Option<T>) -> T {
    match filter {
        Some(filter) => matched.beside(filter),
        None => matched,
    }
}
