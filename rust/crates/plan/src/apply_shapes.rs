//! The join that an apply becomes, once its dependent plan is rows that read no parameter behind one condition.
//!
//! [`joined`] is the join of each kind of apply that emits no truth (Lean `Apply.joinAnswer`, `apply_is_join`), and
//! [`mark_joined`] that of a selection on a mark or on its negation (`selected_in_is_semi`, `selected_not_in_is_anti`).
//! [`is_guarded`] says which computed columns stay NULL for a row without a match (`a_projection_leaves_an_outer_apply`), and
//! [`counted`] which rows an aggregate reads (`aggregate_apply_is_grouped_join`). Their contracts name the kind of the
//! join, its condition and its inputs. That the condition and the rows are those of the dependent plan is what
//! `rules::decorrelate::lift` owes. Verus area `apply_shapes` checks the code.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::{apply_push::ApplyKind, join_push::{self, JoinKind}, plan_shape::Plans, test_stages::Written};
#[cfg(verus_keep_ghost)]
use crate::{plan_shape::Shape, test_stages::Conditions};

#[cfg(verus_keep_ghost)]
verus! {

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
