#![allow(unexpected_cfgs)]

//! The two ends a writer's right to serve rests on, each still naming the evidence Logkeeper gave for it. The seat's log
//! forms them and no caller can: a writer that claims a head passes the answer of a round, never a number. A segment id is
//! the digest of its genesis, which names the database, so an end names its database too.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The committed head one fresh round answered on this seat's own segment, with the epoch the seat writes it at. The log
/// reached this head at this epoch for good. That no later epoch exists was true at the round only.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub struct FreshEnd {
    segment: u128,
    epoch: u64,
    head: u64,
}

/// The end through which Logkeeper settled every append of a segment whose outcome was unknown: the last position of the
/// quorum round that held them, or the end the next segment's genesis names. No later recovery of the segment ends below it.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub struct SettledEnd {
    segment: u128,
    end: u64,
}

#[cfg(verus_keep_ghost)]
verus! {
    impl FreshEnd {
        pub closed spec fn on(self) -> u128 { self.segment }
        pub closed spec fn tenure(self) -> u64 { self.epoch }
        pub closed spec fn at(self) -> u64 { self.head }
    }

    impl SettledEnd {
        pub closed spec fn on(self) -> u128 { self.segment }
        pub closed spec fn at(self) -> u64 { self.end }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl FreshEnd {
    /// The answer of a fresh round on `segment`, written at `epoch`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.on() == segment, out.tenure() == epoch, out.at() == head))]
    pub(crate) fn answered(segment: u128, epoch: u64, head: u64) -> Self { Self { segment, epoch, head } }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.on()))]
    pub fn segment(&self) -> u128 { self.segment }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.tenure()))]
    pub fn epoch(&self) -> u64 { self.epoch }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.at()))]
    pub fn head(&self) -> u64 { self.head }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl SettledEnd {
    /// The settlement of `segment` through `end`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.on() == segment, out.at() == end))]
    pub(crate) fn settled(segment: u128, end: u64) -> Self { Self { segment, end } }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.on()))]
    pub fn segment(&self) -> u128 { self.segment }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.at()))]
    pub fn end(&self) -> u64 { self.end }
}
