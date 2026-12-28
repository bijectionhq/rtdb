//! The records a seat may send.
//!
//! Every record a database's writer appends is an RTDB frame: a reader, a recovery and a fence each open what the
//! segment holds as one. Only [`super::PreparedPlain::finish_frame`] makes a [`SealedRecord`], from the frame it sealed,
//! and [`super::SeatedLog`] and [`crate::seat::Seat`] send nothing else.
//!
//! A frame is sealed for one segment. The record keeps that segment from the header it was sealed under, and a batch and a
//! group keep it for all their records, so a seat never opens a frame to learn where it may go.

#[path = "sealed_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod sealed_step;
#[path = "sealed_w37_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod sealed_w37_step;

use std::ops::{Deref, Range};

use bytes::Bytes;
use logkeeper_contract::{Lsn, Record, SegmentId};
use rtdb_value::error::Result;

use self::sealed_w37_step::Kept;
use super::{claim_rows, commitment::StoredFrame};

/// The segment that records were sealed for.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum SealedFor {
    /// No frame among them names a segment: only a test's raw records.
    #[default]
    Any,
    One(SegmentId),
    /// The records were sealed on both sides of a roll, so no segment takes them all.
    Mixed,
}

impl SealedFor {
    fn and(self, other: Self) -> Self {
        match sealed_w37_step::joined(self.is_bound(), other.is_bound(), self == other) {
            Kept::First => self,
            Kept::Second => other,
            Kept::Neither => Self::Mixed,
        }
    }

    /// Whether the records need a new seal before another segment may take them.
    pub(crate) fn is_bound(self) -> bool { self != Self::Any }
}

/// One log record holding a sealed frame, under the commitment that frame's opening makes, and the segment it is for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SealedRecord(Record, SealedFor);

impl SealedRecord {
    /// The record of `frame` with its opened copy, both encoded from the one opening.
    pub(super) fn of_frame(frame: &StoredFrame<'_>, plain: &[u8]) -> Result<(Self, Bytes)> {
        let commit = frame.opening.commitment()?;
        let (sealed, accepted) = frame.encode_pair(plain)?;
        Ok((Self(Record::new(sealed, commit), SealedFor::One(frame.opening.header.segment())), accepted))
    }

    pub(crate) fn for_segment(&self, segment: SegmentId) -> bool {
        matches!(self.1, SealedFor::One(id) if id == segment) || self.1 == SealedFor::Any
    }

    pub fn into_record(self) -> Record { self.0 }

    /// Any record, for a test of what the log does with one that is no frame.
    #[cfg(any(test, feature = "test-fixtures"))]
    pub fn raw(record: Record) -> Self { Self(record, SealedFor::Any) }
}

impl Deref for SealedRecord {
    type Target = Record;

    fn deref(&self) -> &Record { &self.0 }
}

/// Sealed records at their positions, ready to send.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SealedRows(Vec<(Lsn, Record)>, SealedFor);

impl SealedRows {
    pub fn with_capacity(rows: usize) -> Self { Self(Vec::with_capacity(rows), SealedFor::Any) }

    pub fn one(at: Lsn, record: SealedRecord) -> Self { Self(sealed_step::one(at, record.0), record.1) }

    pub fn push(&mut self, at: Lsn, record: SealedRecord) {
        self.1 = self.1.and(record.1);
        sealed_step::push(&mut self.0, at, record.0)
    }

    pub fn as_slice(&self) -> &[(Lsn, Record)] { &self.0 }

    /// The rows of one of `append_group_ranges`' ranges over these rows.
    #[allow(clippy::indexing_slicing, reason = "`append_group_ranges` gives ranges within the rows it was given.")]
    pub fn group(&self, range: Range<usize>) -> SealedGroup<'_> { SealedGroup(&self.0[range], self.1) }

    /// Any records, for a test of what the log does with records that are no frames.
    #[cfg(any(test, feature = "test-fixtures"))]
    pub fn raw(rows: Vec<(Lsn, Record)>) -> Self { Self(rows, SealedFor::Any) }

    /// Frames that a test sealed itself for `segment`.
    #[cfg(any(test, feature = "test-fixtures"))]
    pub fn raw_for(segment: SegmentId, rows: Vec<(Lsn, Record)>) -> Self { Self(rows, SealedFor::One(segment)) }
}

impl Deref for SealedRows {
    type Target = [(Lsn, Record)];

    fn deref(&self) -> &Self::Target { &self.0 }
}

/// Sealed records one keeper append carries.
#[derive(Clone, Copy, Debug)]
pub struct SealedGroup<'a>(&'a [(Lsn, Record)], SealedFor);

impl<'a> SealedGroup<'a> {
    /// The first position and the records, where the positions leave no gap.
    pub(crate) fn claim(self) -> Option<(Lsn, Claimed)> {
        claim_rows(self.0, Record::clone).map(|(at, records)| (at, Claimed(records, self.1)))
    }

    pub(crate) fn sealed_for(self) -> SealedFor { self.1 }

    /// Any records, for a test of what the log does with records that are no frames.
    #[cfg(any(test, feature = "test-fixtures"))]
    pub fn raw(rows: &'a [(Lsn, Record)]) -> Self { Self(rows, SealedFor::Any) }
}

impl Deref for SealedGroup<'_> {
    type Target = [(Lsn, Record)];

    fn deref(&self) -> &Self::Target { self.0 }
}

/// Sealed records at consecutive positions, as one keeper append sends them.
#[derive(Clone)]
pub(crate) struct Claimed(Vec<Record>, SealedFor);

impl Claimed {
    pub(crate) fn into_records(self) -> Vec<Record> { self.0 }

    pub(crate) fn sealed_for(&self) -> SealedFor { self.1 }

    #[cfg(any(test, feature = "test-fixtures"))]
    pub(crate) fn raw(records: Vec<Record>) -> Self { Self(records, SealedFor::Any) }
}

impl Deref for Claimed {
    type Target = [Record];

    fn deref(&self) -> &[Record] { &self.0 }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_batch_and_its_groups_keep_the_segment_their_frames_were_sealed_for() {
        let sealed = |segment| SealedRecord(Record::new(Bytes::from_static(b"frame"), [0; 32]), SealedFor::One(SegmentId(segment)));
        let mut rows = SealedRows::with_capacity(3);
        rows.push(Lsn(1), sealed(7));
        rows.push(Lsn(2), sealed(7));
        assert_eq!(rows.group(1..2).sealed_for(), SealedFor::One(SegmentId(7)));
        let (at, claimed) = rows.group(0..2).claim().unwrap();
        assert_eq!((at, claimed.sealed_for()), (Lsn(1), SealedFor::One(SegmentId(7))));
        assert_eq!(rows, {
            let mut one = SealedRows::one(Lsn(1), sealed(7));
            one.push(Lsn(2), sealed(7));
            one
        });
        rows.push(Lsn(3), sealed(8));
        assert_eq!(rows.group(0..1).sealed_for(), SealedFor::Mixed);
        rows.push(Lsn(4), sealed(7));
        assert_eq!(rows.group(0..4).sealed_for(), SealedFor::Mixed);
        assert!(!SealedRows::raw(Vec::new()).group(0..0).sealed_for().is_bound());
    }

    #[test]
    fn a_claim_preserves_order_through_the_last_position_and_refuses_wraparound() {
        let start = Lsn(u64::MAX - 1);
        let mut rows = sealed_step::one(start, 7u8);
        assert_eq!(claim_rows(&rows, u8::clone), Some((start, vec![7])));
        sealed_step::push(&mut rows, Lsn(u64::MAX), 3);
        assert_eq!(claim_rows(&rows, u8::clone), Some((start, vec![7, 3])));
        sealed_step::push(&mut rows, Lsn(0), 9);
        assert_eq!(claim_rows(&rows, u8::clone), None);
        let mut gap = sealed_step::one(Lsn(4), 7u8);
        sealed_step::push(&mut gap, Lsn(6), 3);
        assert_eq!(claim_rows(&gap, u8::clone), None);
    }
}
