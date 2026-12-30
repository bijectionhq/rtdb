//! Codec failure classes and the diagnostics that carry caller wording.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Class {
    Invalid,
    Overflow,
    Unsupported,
    Internal,
    ProgramLimit,
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Reason {
    InvalidValue,
    ValueSize,
    NumericOverflow,
    TemporalOverflow,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn number(width_fault: bool) -> Class {
    if width_fault { Class::Internal } else { Class::Overflow }
}

pub(crate) open spec fn time(date: bool) -> Class {
    if date { Class::Invalid } else { Class::Overflow }
}

pub(crate) open spec fn allocation(offset: bool) -> Class {
    if offset { Class::ProgramLimit } else { Class::Invalid }
}

pub(crate) open spec fn json(unsupported_type: bool) -> Class {
    if unsupported_type { Class::Unsupported } else { Class::Invalid }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == number(width_fault),
))]
pub(crate) const fn numeric_class(width_fault: bool) -> Class {
    if !width_fault { Class::Overflow } else { Class::Internal }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == time(date),
))]
pub(crate) const fn temporal_class(date: bool) -> Class {
    if !date { Class::Overflow } else { Class::Invalid }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == allocation(offset),
))]
pub(crate) const fn allocation_class(offset: bool) -> Class {
    if !offset { Class::Invalid } else { Class::ProgramLimit }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == json(unsupported_type),
))]
pub(crate) const fn json_class(unsupported_type: bool) -> Class {
    if !unsupported_type { Class::Invalid } else { Class::Unsupported }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (Reason::InvalidValue, message),
))]
pub(crate) fn invalid<M>(message: M) -> (Reason, M) {
    (Reason::InvalidValue, message)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (Reason::ValueSize, message),
))]
pub(crate) fn size_error<M>(message: M) -> (Reason, M) {
    (Reason::ValueSize, message)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (Reason::NumericOverflow, message),
))]
pub(crate) fn numeric_overflow<M>(message: M) -> (Reason, M) {
    (Reason::NumericOverflow, message)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (Reason::TemporalOverflow, message),
))]
pub(crate) fn temporal_overflow<M>(message: M) -> (Reason, M) {
    (Reason::TemporalOverflow, message)
}
