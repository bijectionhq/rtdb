//! The two cuts of a fork and the evidence that must agree on a birth retry.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How a database was born of its parent.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(verus_keep_ghost, derive(Structural))]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, serde::Serialize, serde::Deserialize))]
#[cfg_attr(not(verus_keep_ghost), serde(deny_unknown_fields))]
pub enum Birth {
    /// A fork of the parent's publication at position `at`, read as of `as_of` when its cut was a time.
    Fork { at: u64, as_of: Option<i64> },
    /// A bitemporal fork of the parent's publication at position `at`, capped at `(valid_time, as_of)`.
    BitemporalFork { at: u64, as_of: Option<i64>, valid_time: i64 },
    /// The parent's declared-loss successor.
    DeclaredLoss,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn fork_birth(at: u64, as_of: Option<i64>, valid_time: Option<i64>) -> Birth {
    match valid_time {
        None => Birth::Fork { at, as_of },
        Some(valid_time) => Birth::BitemporalFork { at, as_of, valid_time },
    }
}

pub open spec fn position(birth: Birth) -> Option<u64> {
    match birth {
        Birth::Fork { at, .. } => Some(at),
        Birth::BitemporalFork { at, .. } => Some(at),
        Birth::DeclaredLoss => None,
    }
}

pub open spec fn system_cut(birth: Birth) -> Option<i64> {
    match birth {
        Birth::Fork { as_of, .. } => as_of,
        Birth::BitemporalFork { as_of, .. } => as_of,
        Birth::DeclaredLoss => None,
    }
}

pub open spec fn valid_cut(birth: Birth) -> Option<i64> {
    match birth {
        Birth::BitemporalFork { valid_time, .. } => Some(valid_time),
        Birth::Fork { .. } => None,
        Birth::DeclaredLoss => None,
    }
}

pub(super) open spec fn retry(database_matches: bool, birth_matches: bool, through: u64, other_through: u64, roots_match: bool) -> bool {
    database_matches && roots_match && birth_matches && through == other_through
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Birth {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == fork_birth(at, as_of, valid_time)))]
    pub const fn fork(at: u64, as_of: Option<i64>, valid_time: Option<i64>) -> Self {
        match valid_time {
            Some(valid_time) => Self::BitemporalFork { at, as_of, valid_time },
            None => Self::Fork { at, as_of },
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == position(self)))]
    pub const fn fork_at(self) -> Option<u64> {
        match self {
            Self::Fork { at, .. } | Self::BitemporalFork { at, .. } => Some(at),
            Self::DeclaredLoss => None,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == system_cut(self)))]
    pub const fn as_of(self) -> Option<i64> {
        match self {
            Self::Fork { as_of, .. } | Self::BitemporalFork { as_of, .. } => as_of,
            Self::DeclaredLoss => None,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == valid_cut(self)))]
    pub const fn valid_time(self) -> Option<i64> {
        match self {
            Self::BitemporalFork { valid_time, .. } => Some(valid_time),
            Self::Fork { .. } | Self::DeclaredLoss => None,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> retry(database_matches, birth_matches, through, other_through, roots_match),
))]
pub(super) fn same_birth(database_matches: bool, birth_matches: bool, through: u64, other_through: u64, roots_match: bool) -> bool {
    database_matches && birth_matches && through == other_through && roots_match
}
