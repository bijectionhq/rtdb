#![allow(unexpected_cfgs)]

use super::{Lsn, Version};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A position in a database's history and its optional cut time in microseconds.
/// At a restore marker the time is the restore cap, if present.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(deny_unknown_fields))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct TerminalCut {
    pub position: u64,
    pub time_micros: Option<i64>,
}

/// Where a suspension stopped the database.
/// The two numbers differ on a database that was imported from another region.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct SuspensionFence {
    /// The last record of the log under the fence.
    pub at: Lsn,
    /// The version of that record. Callers are told this number and no other.
    pub version: Version,
    pub time_micros: Option<i64>,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl SuspensionFence {
    /// The fence as callers are told it, and as they name it in a later order.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.position == self.version.0,
        out.time_micros == self.time_micros,
    ))]
    pub fn told(self) -> TerminalCut { TerminalCut { position: self.version.0, time_micros: self.time_micros } }
}
