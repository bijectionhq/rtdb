//! What is recorded of an object of a recovery point, how it is marked, and when the sent copies are forgotten.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the object that names a stored object records of its bytes.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Recorded {
    /// The SHA-256 digest of the bytes as stored.
    Stored([u8; 32]),
    /// The SHA-256 digest of the bytes that the unit opens to.
    Opened([u8; 32]),
    /// The same, for a unit that an erase can puncture while it is still named.
    OpenedUntilErased([u8; 32]),
    /// No digest. The seal, whose key is bound to the object's name, is all there is to check.
    SealAlone,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn numbered(recorded: Recorded) -> u8 {
    match recorded {
        Recorded::Stored(_) => 0,
        Recorded::Opened(_) => 1,
        Recorded::OpenedUntilErased(_) => 2,
        Recorded::SealAlone => 3,
    }
}

pub open spec fn digested(recorded: Recorded, none: [u8; 32]) -> [u8; 32] {
    match recorded {
        Recorded::Stored(digest) => digest,
        Recorded::Opened(digest) => digest,
        Recorded::OpenedUntilErased(digest) => digest,
        Recorded::SealAlone => none,
    }
}

pub open spec fn filled(held: usize, most: usize) -> bool { held >= most }
}

/// The byte that keeps apart two records of one digest.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == numbered(*recorded)))]
pub(crate) fn kind_of(recorded: &Recorded) -> u8 {
    match recorded {
        Recorded::Stored(_) => 0,
        Recorded::Opened(_) => 1,
        Recorded::OpenedUntilErased(_) => 2,
        Recorded::SealAlone => 3,
    }
}

/// The recorded digest, and `none` where only the seal is checked.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == digested(*recorded, none)))]
pub(crate) fn digest_or(recorded: &Recorded, none: [u8; 32]) -> [u8; 32] {
    match recorded {
        Recorded::Stored(digest) => *digest,
        Recorded::Opened(digest) => *digest,
        Recorded::OpenedUntilErased(digest) => *digest,
        Recorded::SealAlone => none,
    }
}

/// Whether the remembered copies are at their bound, so that all are forgotten before the next one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> filled(held, most)))]
pub(crate) fn is_full(held: usize, most: usize) -> bool {
    held >= most
}
