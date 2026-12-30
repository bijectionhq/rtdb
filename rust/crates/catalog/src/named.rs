//! Numbers that stand beside another one of the same type, each under a type of its own, so that no caller can put one in
//! the place of the other.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::coord::Version;
use rtdb_value::timestamp::Timestamp;

/// A rewrite left out every row below this version, because a drop of the table hides them all.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct DroppedBelow(pub Version);

/// The witnessed time at which a rewrite reclaimed expired receipts.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct RetryFloor(pub Timestamp);

/// The newest version at which a run of a cold manifest ends. The erase that every run has settled is another one.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
pub struct RunsThrough(pub Version);
