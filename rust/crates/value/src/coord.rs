//! Logical history versions and physical log positions.

use serde::{Deserialize, Serialize};
use std::fmt;

/// A place on a database's version line (SHARD-v1 §1): logical. Every transaction and control record has one, a
/// transaction's id is its version, and bases, receipts and feed cursors are versions. A stream's map turns the log
/// position of a record of the stream into its version.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename = "Pos")]
pub struct Version(pub u64);

impl Version {
    /// Converts the offset of a record in a contiguous zero-based log to its history position.
    pub fn from_zero_based_offset(offset: i64) -> Option<Self> {
        u64::try_from(offset).ok().map(|offset| Self(offset + 1))
    }
}

/// A record's place in its Logkeeper segment, as RTDB's foundation records carry it: physical. It is the number
/// Logkeeper's own `Lsn` carries, typed here for the crates below the log. A stream's map turns it into a [`Version`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Lsn(pub u64);

impl fmt::Display for Version {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { self.0.fmt(f) }
}

impl fmt::Display for Lsn {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { self.0.fmt(f) }
}
