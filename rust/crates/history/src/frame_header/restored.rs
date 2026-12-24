//! Signed fields consumed by the restore register, replay and reverse pages.

#![allow(unexpected_cfgs)]

use crate::basis::marker_bytes;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use crate::lineage::RestoreMark;
use logkeeper_contract::Lsn;
use rtdb_value::big_endian as word;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use crate::basis::{RestoreBoundary, RestoreStep, reverse};
use rtdb_value::{coord::Version, timestamp::Timestamp};

/// The control fields of a `Record::Restored` frame opened through `FrameHeader.restore_digest`.
/// `restore_time_micros` is the R127 commit instant assigned to the marker by the writer.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
pub struct RestoredControlFields {
    pub marker_position: Lsn,
    pub marker_version: Version,
    pub cap_position: Version,
    pub cap_time_micros: Option<i64>,
    pub previous_marker: Option<Version>,
    pub restore_time_micros: Option<i64>,
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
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

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl RestoredControlFields {
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures
            out is Some <==> value is Some,
            out matches Some(time) ==> value == Some(time.0),
    ))]
    fn timestamp(value: Option<i64>) -> Option<Timestamp> {
        match value { Some(time) => Some(Timestamp(time)), None => None }
    }

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures out == self.named(),
    ))]
    fn predecessor(&self) -> Option<u64> {
        match self.previous_marker { Some(p) => Some(p.0), None => None }
    }

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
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

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures out == self.admitted(),
    ))]
    pub fn valid(&self) -> bool {
        self.marker_position.0 > 0
            && self.link().checked_time(self.predecessor()).is_some()
    }

    /// Every signed field agrees. Destructuring keeps a new field from being ignored.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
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
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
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

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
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

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl RestoredControlFields {
    /// The common marker prefix determines the length. Three more words
    /// bind the physical slot, previous version (zero at birth) and commit.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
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
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            self.inverse();
            assert(bytes@ =~= self.image());
        }
        Some(bytes)
    }

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures
            out == Self::parse(raw@),
            out matches Some(fields) ==> fields.admitted()
                && raw@ == fields.image() && raw@.len() == fields.width(),
    ))]
    pub(super) fn read(raw: &[u8]) -> Option<Self> {
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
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
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { assert(rest@ =~= tail@.skip(16)); }
        if !fields.valid() { return None; }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            fields.inverse();
            assert(time as i64 as u64 == time) by (bit_vector);
            assert(fields.mark() == mark);
            assert(tail@ =~= fields.suffix());
        }
        Some(fields)
    }
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

type Fields = RestoredControlFields;

pub open spec fn caps(rows: Seq<Fields>) -> Seq<u64> {
    Seq::new(rows.len(), |i: int| rows[i].cap_position.0)
}

/// Entry i against every newer entry. Nothing here refers to a page.
pub open spec fn edge(rows: Seq<Fields>, i: int) -> bool {
    &&& rows[i].admitted()
    &&& i > 0 ==> {
        &&& rows[i - 1].named() == Some(rows[i].marker_version.0)
        &&& rows[i].marker_position.0 < rows[i - 1].marker_position.0
        &&& rows[i].restore_time_micros.unwrap() < rows[i - 1].restore_time_micros.unwrap()
    }
    &&& forall|j: int| 0 <= j < i ==>
        !(rows[i].cap_position.0 < (#[trigger] rows[j]).cap_position.0 < rows[i].marker_version.0)
}

pub open spec fn linked(rows: Seq<Fields>) -> bool {
    forall|i: int| 0 <= i < rows.len() ==> #[trigger] edge(rows, i)
}

/// The boundary after these entries keeps their exact remaining effect.
pub open spec fn remains(next: RestoreBoundary, rows: Seq<Fields>) -> bool {
    &&& rows.len() > 0
    &&& reverse::represents(Some(next), caps(rows))
    &&& rows.last().named() == Some(next.bounds().0)
    &&& rows.last().marker_position.0 == next.bounds().1
    &&& rows.last().restore_time_micros == Some(next.bounds().2)
}

/// One more entry keeps every earlier judgment and adds its own.
pub proof fn extend(rows: Seq<Fields>, next: Fields)
    requires linked(rows),
    ensures
        caps(rows.push(next)) == caps(rows).push(next.cap_position.0),
        linked(rows.push(next)) == edge(rows.push(next), rows.len() as int),
{
    let more = rows.push(next);
    assert(caps(more) =~= caps(rows).push(next.cap_position.0));
    if edge(more, rows.len() as int) {
        assert forall|i: int| 0 <= i < more.len() implies #[trigger] edge(more, i) by {
            if i < rows.len() {
                assert(edge(rows, i));
                assert forall|j: int| 0 <= j < i implies
                    !(more[i].cap_position.0 < (#[trigger] more[j]).cap_position.0 < more[i].marker_version.0) by {
                    assert(more[j] == rows[j]);
                }
            }
        }
    }
}

/// The boundary's scalar decision is the last edge of the full history.
pub proof fn decided(newer: Option<RestoreBoundary>, rows: Seq<Fields>, next: Fields)
    requires match newer { Some(b) => remains(b, rows), None => rows.len() == 0 },
    ensures
        reverse::accepts(
            newer, next.projected(), next.named(), next.marker_position.0, caps(rows),
        ) == edge(rows.push(next), rows.len() as int),
{
    let more = rows.push(next);
    let n = rows.len() as int;
    let all = caps(rows);
    assert forall|j: int| 0 <= j < n implies all[j] == (#[trigger] more[j]).cap_position.0 by {}
    if edge(more, n) {
        assert forall|q: u64| #[trigger] all.contains(q)
            implies !(next.cap_position.0 < q < next.marker_version.0) by {
            let j = choose|j: int| 0 <= j < all.len() && all[j] == q;
            assert(more[j].cap_position.0 == q);
        }
    }
    if forall|q: u64| #[trigger] all.contains(q) ==> !(next.cap_position.0 < q < next.marker_version.0) {
        assert forall|j: int| 0 <= j < n implies
            !(more[n].cap_position.0 < (#[trigger] more[j]).cap_position.0 < more[n].marker_version.0) by {
            assert(all.contains(all[j]));
        }
    }
    if n > 0 { assert(more[n - 1] == rows.last()); }
}

/// Any newest-first prefix of a linked history is linked.
pub proof fn linked_prefix(rows: Seq<Fields>, count: int)
    requires linked(rows), 0 <= count <= rows.len(),
    ensures linked(rows.take(count)),
{
    let early = rows.take(count);
    assert forall|i: int| 0 <= i < count implies #[trigger] edge(early, i) by {
        assert(edge(rows, i));
        assert forall|j: int| 0 <= j < i implies
            !(early[i].cap_position.0 < (#[trigger] early[j]).cap_position.0 < early[i].marker_version.0) by {
            assert(early[j] == rows[j]);
        }
    }
}

} // verus!
