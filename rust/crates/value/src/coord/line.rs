#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A place on a database's version line (SHARD-v1 §1): logical. Every transaction and control record has one, a
/// transaction's id is its version, and bases, receipts and feed cursors are versions. A stream's map turns the log
/// position of a record of the stream into its version.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(rename = "Pos"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct Version(pub u64);

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Version {
    /// The version after this one, none past the last.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == if self.0 < u64::MAX { Some(Version((self.0 + 1) as u64)) } else { None },
    ))]
    pub fn next(self) -> Option<Self> {
        if self.0 == u64::MAX { return None; }
        Some(Self(self.0 + 1))
    }

    /// The version before this one, none before the first.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == if self.0 > 0 { Some(Version((self.0 - 1) as u64)) } else { None },
    ))]
    pub fn previous(self) -> Option<Self> {
        if self.0 == 0 { return None; }
        Some(Self(self.0 - 1))
    }

    /// The version after this one, and the last one for itself: a bound to compare with, never a version to give out.
    /// A version that has a transaction id is not the last one.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.0 == if self.0 < u64::MAX { self.0 + 1 } else { u64::MAX as int },
    ))]
    pub fn next_or_last(self) -> Self {
        if self.0 == u64::MAX { self } else { Self(self.0 + 1) }
    }

    /// The version that ends what lies below this one, and 0 for itself. No commit has version 0.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.0 == if self.0 > 0 { self.0 - 1 } else { 0 }))]
    pub fn previous_or_first(self) -> Self {
        Self(self.0.saturating_sub(1))
    }
}

/// A record's place in its Logkeeper segment, as RTDB's foundation records carry it: physical. It is the number
/// Logkeeper's own `Lsn` carries, typed here for the crates below the log. A stream's map turns it into a [`Version`].
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct Lsn(pub u64);

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Lsn {
    /// The position after this one, none past the last.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == if self.0 < u64::MAX { Some(Lsn((self.0 + 1) as u64)) } else { None },
    ))]
    pub fn next(self) -> Option<Self> {
        if self.0 == u64::MAX { return None; }
        Some(Self(self.0 + 1))
    }

    /// The position before this one, none before the first.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == if self.0 > 0 { Some(Lsn((self.0 - 1) as u64)) } else { None },
    ))]
    pub fn previous(self) -> Option<Self> {
        if self.0 == 0 { return None; }
        Some(Self(self.0 - 1))
    }
}

/// The head version installed by a database writer.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, PartialOrd, Ord, Hash))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct WriterEpoch(pub u64);
