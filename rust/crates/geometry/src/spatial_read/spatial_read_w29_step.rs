//! What an exact spatial read answers from a test, and when an empty region needs a test at all.
//!
//! `verification/verus/w29_c16_steps` mounts this file and `rust/crates/geometry` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use super::selection::Predicate;
use crate::predicates::{Classification, TopologyPredicate};

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A value that passes a test without a measurement matches, and has no score.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Some) == passes,
        out matches Some(score) ==> score is None,
))]
pub(super) fn unscored(passes: bool) -> Option<Option<f64>> {
    if passes { Some(None) } else { None }
}

/// A place without an observed position has no class, and one with a class matches only that class.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Some) == (actual == Some(expected)),
        out matches Some(score) ==> score is None,
))]
pub(super) fn classified(actual: Option<Classification>, expected: Classification) -> Option<Option<f64>> {
    let Some(found) = actual else { return None };
    let same = match expected {
        Classification::Inside => matches!(found, Classification::Inside),
        Classification::Outside => matches!(found, Classification::Outside),
        Classification::Uncertain => matches!(found, Classification::Uncertain),
        Classification::Unknown => matches!(found, Classification::Unknown),
    };
    unscored(same)
}

/// The topology that an empty region is tested with against itself. No other predicate ends its cover there.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Some) == (empty && predicate is Topology),
        out matches Some(operation) ==> predicate == Predicate::Topology(operation),
))]
pub(super) fn tested_when_empty(predicate: Predicate, empty: bool) -> Option<TopologyPredicate> {
    if !empty { return None; }
    match predicate {
        Predicate::Topology(operation) => Some(operation),
        Predicate::All
        | Predicate::WithinDistance(_)
        | Predicate::Classification(_)
        | Predicate::Nearest { .. } => None,
    }
}
