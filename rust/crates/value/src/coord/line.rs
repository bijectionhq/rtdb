#![allow(unexpected_cfgs)]

/// A place on a database's version line (SHARD-v1 §1): logical. Every transaction and control record has one, a
/// transaction's id is its version, and bases, receipts and feed cursors are versions. A stream's map turns the log
/// position of a record of the stream into its version.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize))]
#[cfg_attr(not(verus_keep_ghost), serde(rename = "Pos"))]
pub struct Version(pub u64);

/// A record's place in its Logkeeper segment, as RTDB's foundation records carry it: physical. It is the number
/// Logkeeper's own `Lsn` carries, typed here for the crates below the log. A stream's map turns it into a [`Version`].
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize))]
pub struct Lsn(pub u64);

/// The head version installed by a database writer.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq, PartialOrd, Ord, Hash))]
pub struct WriterEpoch(pub u64);
