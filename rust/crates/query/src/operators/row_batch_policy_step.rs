//! Batch requirements and the admissible leaves of a direct join.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Fixed {
    Fill,
    Parameter,
    Neither,
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Predicate {
    Conjunction,
    Equality,
    Refuse,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn candidate(nested: bool, cross: bool, conditioned: bool) -> bool {
    !nested && !cross && conditioned
}

pub open spec fn pair(left: bool, right: bool) -> bool { left && right }

pub open spec fn accepted(typed: bool, spans: bool) -> bool { typed && spans }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == (kind is Fill), out.1 == (kind is Parameter),
))]
pub(crate) fn fixed(kind: Fixed) -> (bool, bool) {
    match kind {
        Fixed::Fill => (true, false),
        Fixed::Parameter => (false, true),
        Fixed::Neither => (false, false),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == candidate(nested, cross, conditioned),
))]
pub(crate) fn try_direct(nested: bool, cross: bool, conditioned: bool) -> bool {
    conditioned && !nested && !cross
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == pair(left, right),
))]
pub(crate) fn two_scans(left: bool, right: bool) -> bool {
    left && right
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if and { Predicate::Conjunction }
        else if equal { Predicate::Equality } else { Predicate::Refuse },
))]
pub(crate) fn predicate(and: bool, equal: bool) -> Predicate {
    if and { Predicate::Conjunction }
    else if equal { Predicate::Equality }
    else { Predicate::Refuse }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == accepted(typed, spans),
))]
pub(crate) fn direct_equality(typed: bool, spans: bool) -> bool {
    typed && spans
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !column,
))]
pub(crate) fn computed_key(column: bool) -> bool {
    !column
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !computable,
))]
pub(crate) fn requires_limit(computable: bool) -> bool {
    !computable
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> first == Some(true),
))]
pub(crate) fn scan_input(first: Option<bool>) -> bool {
    match first {
        Some(scan) => scan,
        None => false,
    }
}
