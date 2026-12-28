#![allow(unexpected_cfgs)]

//! The two ends a writer's right to serve rests on, each still naming the evidence Logkeeper gave for it. The seat's log
//! forms them and no caller can: a writer that claims a head passes the answer of a round, never a number. A segment id is
//! the digest of its genesis, which names the database. Both ends also name it outright: a round and a settlement are
//! compared with each other across a roll, and with a prefix, which has no segment.

use rtdb_storage_encoding::coord::{DatabaseId, WriterEpoch};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The committed head of `database` that one fresh round answered on this seat's own segment, with the epoch the seat
/// writes it at. The log reached this head at this epoch for good. That no later epoch exists was true at the round only.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct FreshEnd {
    database: DatabaseId,
    segment: u128,
    epoch: u64,
    head: u64,
}

/// The end through which Logkeeper settled every append of a segment of `database` whose outcome was unknown: the last
/// position of the quorum round that held them, or the end the next segment's genesis names. No later recovery of the segment ends below it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct SettledEnd {
    database: DatabaseId,
    segment: u128,
    end: u64,
}

#[cfg(verus_keep_ghost)]
verus! {
    impl FreshEnd {
        pub closed spec fn owner(self) -> DatabaseId { self.database }
        pub closed spec fn on(self) -> u128 { self.segment }
        pub closed spec fn tenure(self) -> u64 { self.epoch }
        pub closed spec fn at(self) -> u64 { self.head }
    }

    impl SettledEnd {
        pub closed spec fn owner(self) -> DatabaseId { self.database }
        pub closed spec fn on(self) -> u128 { self.segment }
        pub closed spec fn at(self) -> u64 { self.end }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl FreshEnd {
    /// The answer of a fresh round on `segment` of `database`, written at `epoch`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.owner() == database, out.on() == segment, out.tenure() == epoch.0, out.at() == head,
    ))]
    pub(crate) fn answered(database: DatabaseId, segment: u128, epoch: WriterEpoch, head: u64) -> Self {
        Self { database, segment, epoch: epoch.0, head }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.owner()))]
    pub fn database(&self) -> DatabaseId { self.database }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.on()))]
    pub fn segment(&self) -> u128 { self.segment }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.tenure()))]
    pub fn epoch(&self) -> u64 { self.epoch }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.at()))]
    pub fn head(&self) -> u64 { self.head }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl SettledEnd {
    /// The settlement of `segment` of `database` through `end`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.owner() == database, out.on() == segment, out.at() == end,
    ))]
    pub(crate) fn settled(database: DatabaseId, segment: u128, end: u64) -> Self { Self { database, segment, end } }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.owner()))]
    pub fn database(&self) -> DatabaseId { self.database }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.on()))]
    pub fn segment(&self) -> u128 { self.segment }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.at()))]
    pub fn end(&self) -> u64 { self.end }
}
