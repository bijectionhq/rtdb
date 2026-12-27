//! What one decision of an embedded database does. The signed header of its frame says it, and so does its body.

#![allow(unexpected_cfgs)]

use rtdb_value::codec::CanonicalCodec;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A submit makes a version. A register makes one where a hold takes a position, and otherwise leaves the version, as the
/// other five always do.
#[derive(Clone, Copy, CanonicalCodec)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, Hash))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum DecisionKind {
    #[codec(tag = 1)]
    Submit,
    #[codec(tag = 2)]
    Register,
    #[codec(tag = 3)]
    Answers,
    #[codec(tag = 4)]
    Firing,
    #[codec(tag = 5)]
    Collection,
    #[codec(tag = 6)]
    Witness,
    #[codec(tag = 7)]
    Publication,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl DecisionKind {
    /// Whether a decision of this kind can stand `ordinal` decisions behind the one that made its version. At 0 it made the
    /// version itself.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == match self {
        Self::Submit => ordinal == 0,
        Self::Register => true,
        _ => ordinal > 0,
    }))]
    pub fn stands_at(self, ordinal: u32) -> bool {
        match self {
            Self::Submit => ordinal == 0,
            Self::Register => true,
            Self::Answers | Self::Firing | Self::Collection | Self::Witness | Self::Publication => ordinal > 0,
        }
    }
}
