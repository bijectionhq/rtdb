//! Pure decision steps for head-look birth and end reporting.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Category of a birth lookup result.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum BirthKind {
    Signed,
    Unsigned,
    NeverBorn,
    Unreadable,
}

/// Exit code for a birth lookup. Zero stands only for a signed birth.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == 0 <==> kind is Signed,
    out == 10 <==> kind is Unsigned,
    out == 11 <==> kind is NeverBorn,
    out == 13 <==> kind is Unreadable,
    out != 1,
))]
pub(crate) fn birth_exit_code(kind: BirthKind) -> u8 {
    match kind {
        BirthKind::Signed => 0,
        BirthKind::Unsigned => 10,
        BirthKind::NeverBorn => 11,
        BirthKind::Unreadable => 13,
    }
}
