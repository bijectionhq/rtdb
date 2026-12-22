//! Signed fields consumed by the restore register, replay and reverse pages.

#![allow(unexpected_cfgs)]

use crate::basis::marker_bytes;
#[cfg(verus_keep_ghost)]
use crate::lineage::RestoreMark;
use logkeeper_contract::Lsn;
use rtdb_value::big_endian as word;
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

    /// Every signed field agrees. Destructuring keeps a new field from being ignored.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (*self == *other),
    ))]
    pub fn same(&self, other: &Self) -> bool {
        let Self {
            marker_position, marker_version, cap_position, cap_time_micros, previous_marker: _, restore_time_micros,
        } = *self;
        marker_position.0 == other.marker_position.0
            && marker_version.0 == other.marker_version.0
            && cap_position.0 == other.cap_position.0
            && cap_time_micros == other.cap_time_micros
            && self.predecessor() == other.predecessor()
            && restore_time_micros == other.restore_time_micros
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

#[cfg(verus_keep_ghost)]
verus! {

impl RestoredControlFields {
    pub open spec fn mark(self) -> RestoreMark {
        RestoreMark {
            position: self.cap_position.0,
            at: self.marker_version.0,
            cap: Timestamp(self.cap_time_micros.unwrap_or(i64::MIN)),
        }
    }

    pub open spec fn suffix(self) -> Seq<u8> {
        word::bytes(self.marker_position.0)
            + word::bytes(self.named().unwrap_or(0))
            + word::bytes(self.restore_time_micros.unwrap() as u64)
    }

    pub open spec fn image(self) -> Seq<u8> {
        marker_bytes::frame(self.mark()) + self.suffix()
    }

    pub open spec fn width(self) -> int {
        if self.cap_time_micros is None { 40int } else { 48int }
    }

    #[verifier::opaque]
    pub open spec fn parse(raw: Seq<u8>) -> Option<Self> {
        match marker_bytes::first(raw) {
            Some((mark, tail)) if tail.len() == 24 => {
                let name = word::value(tail.skip(8));
                let fields = Self {
                    marker_position: Lsn(word::value(tail)),
                    marker_version: Version(mark.at),
                    cap_position: Version(mark.position),
                    cap_time_micros: if mark.cap.0 == i64::MIN { None } else { Some(mark.cap.0) },
                    previous_marker: if name == 0 { None } else { Some(Version(name)) },
                    restore_time_micros: Some(word::value(tail.skip(16)) as i64),
                };
                if fields.admitted() { Some(fields) } else { None }
            },
            _ => None,
        }
    }

    pub proof fn inverse(self)
        requires self.admitted(),
        ensures Self::parse(self.image()) == Some(self), self.image().len() == self.width(),
    {
        reveal(RestoredControlFields::parse);
        let slot = self.marker_position.0;
        let name = self.named().unwrap_or(0);
        let time = self.restore_time_micros.unwrap();
        word::value_bytes(slot);
        word::value_bytes(name);
        word::value_bytes(time as u64);
        assert(time as u64 as i64 == time) by (bit_vector);
        assert(self.suffix().take(8) =~= word::bytes(slot));
        assert(self.suffix().skip(8).take(8) =~= word::bytes(name));
        assert(self.suffix().skip(16).take(8) =~= word::bytes(time as u64));
        marker_bytes::recover(self.mark(), self.suffix());
    }

    pub proof fn closed(self, extra: Seq<u8>)
        requires self.admitted(), extra.len() > 0,
        ensures Self::parse(self.image() + extra) is None,
    {
        reveal(RestoredControlFields::parse);
        vstd::seq_lib::lemma_concat_associative(marker_bytes::frame(self.mark()), self.suffix(), extra);
        marker_bytes::recover(self.mark(), self.suffix() + extra);
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RestoredControlFields {
    /// The common marker prefix determines the length. Three more words
    /// bind the physical slot, previous version (zero at birth) and commit.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is Some <==> self.admitted(),
            out matches Some(raw) ==> raw@ == self.image()
                && raw@.len() == self.width() && Self::parse(raw@) == Some(*self),
    ))]
    pub(super) fn write(&self) -> Option<Vec<u8>> {
        if !self.valid() { return None; }
        let mut bytes = Vec::with_capacity(if self.cap_time_micros.is_some() { 48 } else { 40 });
        if !marker_bytes::append(&mut bytes, self.link().mark()) { return None; }
        bytes.extend_from_slice(&word::encode(self.marker_position.0));
        bytes.extend_from_slice(&word::encode(self.predecessor().unwrap_or(0)));
        bytes.extend_from_slice(&word::encode(self.restore_time_micros? as u64));
        #[cfg(verus_keep_ghost)]
        proof! {
            self.inverse();
            assert(bytes@ =~= self.image());
        }
        Some(bytes)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out == Self::parse(raw@),
            out matches Some(fields) ==> fields.admitted()
                && raw@ == fields.image() && raw@.len() == fields.width(),
    ))]
    pub(super) fn read(raw: &[u8]) -> Option<Self> {
        #[cfg(verus_keep_ghost)]
        proof! { reveal(RestoredControlFields::parse); }
        let (mark, tail) = marker_bytes::split(raw)?;
        if tail.len() != 24 { return None; }
        let (slot, rest) = word::split(tail)?;
        let (name, rest) = word::split(rest)?;
        let (time, _) = word::split(rest)?;
        let fields = Self {
            marker_position: Lsn(slot),
            marker_version: Version(mark.at),
            cap_position: Version(mark.position),
            cap_time_micros: mark.cap_time_micros(),
            previous_marker: if name == 0 { None } else { Some(Version(name)) },
            restore_time_micros: Some(time as i64),
        };
        #[cfg(verus_keep_ghost)]
        proof! { assert(rest@ =~= tail@.skip(16)); }
        if !fields.valid() { return None; }
        #[cfg(verus_keep_ghost)]
        proof! {
            fields.inverse();
            assert(time as i64 as u64 == time) by (bit_vector);
            assert(fields.mark() == mark);
            assert(tail@ =~= fields.suffix());
        }
        Some(fields)
    }
}
