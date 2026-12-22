//! Signed fields consumed by the restore register, replay and reverse pages.

#![allow(unexpected_cfgs)]

use logkeeper_contract::Lsn;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;
#[cfg(verus_keep_ghost)]
use crate::basis::{RestoreStep, reverse};
use rtdb_value::{coord::Version, timestamp::Timestamp};

/// The control fields of a `Record::Restored` frame opened through `FrameHeader.restore_digest`.
/// `restore_time_micros` is the R127 commit instant assigned to the marker by the writer.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub struct RestoredControlFields {
    pub marker_position: Lsn,
    pub marker_version: Version,
    pub cap_position: Version,
    pub cap_time_micros: Option<i64>,
    pub previous_marker: Option<Version>,
    pub restore_time_micros: Option<i64>,
}

#[cfg(verus_keep_ghost)]
verus! {

impl RestoredControlFields {
    pub open spec fn projected(self) -> crate::basis::RestoreLink {
        crate::basis::RestoreLink {
            cap: self.cap_position,
            cap_time: match self.cap_time_micros { None => None, Some(t) => Some(Timestamp(t)) },
            marker: self.marker_version,
            marker_commit: match self.restore_time_micros { None => None, Some(t) => Some(Timestamp(t)) },
        }
    }

    pub open spec fn named(self) -> Option<u64> {
        match self.previous_marker { None => None, Some(p) => Some(p.0) }
    }

    pub open spec fn admitted(self) -> bool {
        0 < self.marker_position.0 && self.projected().record(self.named())
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RestoredControlFields {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is Some <==> value is Some,
            out matches Some(time) ==> value == Some(time.0),
    ))]
    fn timestamp(value: Option<i64>) -> Option<Timestamp> {
        match value { Some(time) => Some(Timestamp(time)), None => None }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == self.named(),
    ))]
    fn predecessor(&self) -> Option<u64> {
        match self.previous_marker { Some(p) => Some(p.0), None => None }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == self.projected(),
    ))]
    pub fn link(&self) -> crate::basis::RestoreLink {
        crate::basis::RestoreLink {
            cap: self.cap_position,
            cap_time: Self::timestamp(self.cap_time_micros),
            marker: self.marker_version,
            marker_commit: Self::timestamp(self.restore_time_micros),
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == self.admitted(),
    ))]
    pub fn valid(&self) -> bool {
        self.marker_position.0 > 0
            && self.link().checked_time(self.predecessor()).is_some()
    }

    /// Check this opened record against every newer record read so far.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires reverse::represents(newer, all@),
        ensures
            !(out is Discontinuous) <==>
                reverse::accepts(newer, self.projected(), self.named(), self.marker_position.0, all@),
            out is Birth <==> (self.previous_marker is None && reverse::accepts(
                newer, self.projected(), self.named(), self.marker_position.0, all@,
            )),
            out matches RestoreStep::Earlier(next) ==> {
                &&& self.previous_marker == Some(Version(next.bounds().0))
                &&& next.bounds().1 == self.marker_position.0
                &&& self.restore_time_micros == Some(next.bounds().2)
                &&& reverse::represents(Some(next), all@.push(self.cap_position.0))
            },
    ))]
    pub fn backlink(
        &self, newer: Option<crate::basis::RestoreBoundary>,
        #[cfg(verus_keep_ghost)] all: Ghost<Seq<u64>>,
    ) -> crate::basis::RestoreStep {
        crate::basis::RestoreBoundary::step(
            newer, self.link(), self.predecessor(), self.marker_position.0,
            #[cfg(verus_keep_ghost)] all,
        )
    }
}
