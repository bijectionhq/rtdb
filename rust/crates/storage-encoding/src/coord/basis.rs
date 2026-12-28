//! Typed log and database cuts over the wire layout and comparison of a single version line.

use super::{Cut, DatabaseId, Version, cut_line};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl DatabaseId {
    /// Admits the exact 16-byte database identity from a protocol message.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Some <==> bytes@.len() == 16,
        out matches Some(id) ==> id.0@ == bytes@,
    ))]
    pub fn from_slice(bytes: &[u8]) -> Option<Self> {
        Some(Self(cut_line::database(bytes)?))
    }
}

/// The log identity a submission binds.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq, Ord, PartialOrd, Hash, serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct LogId([u8; 32]);

#[cfg(verus_keep_ghost)]
verus! {
    impl LogId {
        pub closed spec fn identity(self) -> Seq<u8> { self.0@ }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl LogId {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.identity() == bytes@))]
    pub const fn from_bytes(bytes: [u8; 32]) -> Self { Self(bytes) }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.identity()))]
    pub const fn bytes(self) -> [u8; 32] { self.0 }
}

/// A submitted predecessor or result on one database log.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq, Hash, serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct LogCut {
    pub log: LogId,
    pub through: Version,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl LogCut {
    /// Log identifiers are opaque. An equal version in another log is incomparable.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == cut_line::order_spec(self.log.identity() == other.log.identity(), self.through.0, other.through.0),
    ))]
    pub fn order(self, other: Self) -> Option<std::cmp::Ordering> {
        cut_line::order(cut_line::same_log(self.log.0, other.log.0), self.through.0, other.through.0)
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Cut {
    pub const WIDTH: usize = 24;

    /// The order of `self` and `other` on their database's version line, or `None` when they name different databases
    /// and no order exists between them.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == cut_line::order_spec(self.database == other.database, self.version.0, other.version.0),
    ))]
    pub fn order(self, other: Self) -> Option<std::cmp::Ordering> {
        cut_line::order(self.database.same(other.database), self.version.0, other.version.0)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out@ == cut_line::basis_spec(self.database.0@, self.version.0),
    ))]
    pub fn to_bytes(self) -> [u8; Self::WIDTH] {
        cut_line::encode(self.database.0, self.version.0)
    }
}
