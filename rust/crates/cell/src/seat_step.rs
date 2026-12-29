//! Maintenance admission of a seat.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(crate) enum Admission { Bind, NoWriter }

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn admitted(writer: bool) -> Admission {
    if writer { Admission::Bind } else { Admission::NoWriter }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == admitted(writer),
))]
pub(crate) fn maintenance(writer: bool) -> Admission {
    match writer { true => Admission::Bind, false => Admission::NoWriter }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> admission is Bind,
))]
pub(crate) fn binding(admission: Admission) -> Option<()> {
    match admission { Admission::Bind => Some(()), Admission::NoWriter => None }
}
