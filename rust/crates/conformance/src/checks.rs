//! Verdicts on a single observation. The runner owns the saved marks and supplies their values.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;
use rtdb_typed_model::{changes::ChangeAction, query::Shape, submit::Mutation};
use crate::ReadAnswer;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (*op is Fence),
))]
pub(crate) fn writes_fence(op: &Mutation) -> bool {
    matches!(op, Mutation::Fence(_))
}

/// A fixture may leave the competitor unspecified, but an ordinary failed assertion must name one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> guard == wanted && actual.is_some()
        && (expected.is_none() || actual == expected),
))]
pub(crate) fn failed_guard(guard: usize, actual: Option<u64>, wanted: usize, expected: Option<u64>) -> bool {
    match (actual, expected) {
        (Some(at), Some(target)) => guard == wanted && at == target,
        (Some(_), None) => guard == wanted,
        (None, _) => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> mutation == wanted && owners > 0 && missing > 0,
))]
pub(crate) fn building(mutation: usize, wanted: usize, owners: u32, missing: u64) -> bool {
    mutation == wanted && owners != 0 && missing != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> guard == wanted && predecessor >= minimum,
))]
pub(crate) fn future_basis(guard: usize, wanted: usize, predecessor: u64, minimum: u64) -> bool {
    guard == wanted && minimum <= predecessor
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (uncovered || same_identity) && current.0 >= previous.0
        && current.1 <= previous.1 && current.2 == previous.2,
))]
pub(crate) fn progressed(
    uncovered: bool, same_identity: bool, previous: (u64, u64, u32), current: (u64, u64, u32),
) -> bool {
    (same_identity || uncovered) && previous.0 <= current.0
        && previous.1 >= current.1 && previous.2 == current.2
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> match *shape {
        Shape::Rows { .. } | Shape::PrimaryRows { .. } => *answer is Rows,
        Shape::Text { .. } | Shape::Spatial { .. } => *answer is Ranked,
        Shape::Vector { .. } => *answer is Nearest,
        Shape::Fuse { .. } => *answer is Fused,
        _ => false,
    },
))]
pub(crate) fn row_shape(shape: &Shape, answer: &ReadAnswer) -> bool {
    matches!((shape, answer),
        (Shape::Rows { .. } | Shape::PrimaryRows { .. }, ReadAnswer::Rows(_))
        | (Shape::Text { .. } | Shape::Spatial { .. }, ReadAnswer::Ranked(_))
        | (Shape::Vector { .. }, ReadAnswer::Nearest(_))
        | (Shape::Fuse { .. }, ReadAnswer::Fused(_)))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> match equal { Some(same) => same, None => expected_null },
))]
pub(crate) fn cell(equal: Option<bool>, expected_null: bool) -> bool {
    equal.unwrap_or(expected_null)
}

/// An image-only fixture tolerates absent evidence, never contradictory evidence.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!required || provided == expected) && match provided {
        None => true,
        Some(n) => n == before && ((n == 0 && (*action is Put))
            || (n == 1 && ((*action is Put) || (*action is Delete)))),
    },
))]
pub(crate) fn transition(
    action: &ChangeAction, before: usize, provided: Option<u32>, expected: Option<u32>, required: bool,
) -> bool {
    if required && provided != expected { return false; }
    match provided {
        None => true,
        Some(n) => n <= 1 && n as usize == before
            && (matches!(action, ChangeAction::Put(_)) || (matches!(action, ChangeAction::Delete) && n == 1)),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.is_some() <==> floor < requested,
        out matches Some(at) ==> at == floor,
))]
pub(crate) fn clamp_at(floor: u64, requested: u64) -> Option<u64> {
    if floor < requested { Some(floor) } else { None }
}

#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Eq, PartialEq))]
pub enum EventKind {
    InstantSeries,
    Put,
    Touched,
    Delete,
    Erased,
    ErasedAddress,
    Schema,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl EventKind {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures match out {
            EventKind::Put => *action is Put,
            EventKind::Touched => *action is Touched,
            EventKind::Delete => *action is Delete,
            EventKind::Erased => *action is Erased,
            EventKind::ErasedAddress => *action is ErasedAddress,
            EventKind::InstantSeries => *action is InstantSeries,
            EventKind::Schema => *action is Schema,
        },
    ))]
    pub(crate) fn of(action: &ChangeAction) -> Self {
        match action {
            ChangeAction::Put(_) => Self::Put,
            ChangeAction::Touched => Self::Touched,
            ChangeAction::Delete => Self::Delete,
            ChangeAction::Erased => Self::Erased,
            ChangeAction::ErasedAddress => Self::ErasedAddress,
            ChangeAction::InstantSeries(_) => Self::InstantSeries,
            ChangeAction::Schema => Self::Schema,
        }
    }
}
