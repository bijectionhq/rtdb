//! Numbers that stand beside another one of the same type, each under a type of its own, so that no caller can put one in
//! the place of the other.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::coord::Version;
use rtdb_value::timestamp::Timestamp;

/// A rewrite left out every row below this version, because a drop of the table hides them all.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, PartialOrd, Ord))]
pub struct DroppedBelow(pub Version);

/// The witnessed time at which a rewrite reclaimed expired receipts.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, PartialOrd, Ord))]
pub struct RetryFloor(pub Timestamp);

/// The newest version at which a run of a cold manifest ends. The erase that every run has settled is another one.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize))]
pub struct RunsThrough(pub Version);
