//! The records a seat may send.
//!
//! Every record a database's writer appends is an RTDB frame: a reader, a recovery and a fence each open what the
//! segment holds as one. Only [`super::PreparedPlain::finish_frame`] makes a [`SealedRecord`], from the frame it sealed,
//! and [`super::SeatedLog`] and [`crate::seat::Seat`] send nothing else.

#[path = "sealed_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod sealed_step;

use std::ops::{Deref, Range};

use bytes::Bytes;
use logkeeper_contract::{Lsn, Record};
use rtdb_value::error::Result;

use super::{claim_rows, commitment::StoredFrame};

/// One log record holding a sealed frame, under the commitment that frame's opening makes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SealedRecord(Record);

impl SealedRecord {
    /// The record of `frame` with its opened copy, both encoded from the one opening.
    pub(super) fn of_frame(frame: &StoredFrame<'_>, plain: &[u8], masking: bool) -> Result<(Self, Bytes)> {
        let commit = frame.opening.commitment()?;
        let (sealed, accepted) = frame.encode_pair(plain)?;
        let record = if masking { Record::masking(sealed, commit) } else { Record::plain(sealed, commit) };
        Ok((Self(record), accepted))
    }

    pub fn into_record(self) -> Record { self.0 }

    /// Any record, for a test of what the log does with one that is no frame.
    #[cfg(any(test, feature = "test-fixtures"))]
    pub fn raw(record: Record) -> Self { Self(record) }
}

impl Deref for SealedRecord {
    type Target = Record;

    fn deref(&self) -> &Record { &self.0 }
}

/// Sealed records at their positions, ready to send.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SealedRows(Vec<(Lsn, Record)>);

impl SealedRows {
    pub fn with_capacity(rows: usize) -> Self { Self(Vec::with_capacity(rows)) }

    pub fn one(at: Lsn, record: SealedRecord) -> Self { Self(sealed_step::one(at, record.0)) }

    pub fn push(&mut self, at: Lsn, record: SealedRecord) { sealed_step::push(&mut self.0, at, record.0) }

    pub fn as_slice(&self) -> &[(Lsn, Record)] { &self.0 }

    /// The rows of one of `append_group_ranges`' ranges over these rows.
    #[allow(clippy::indexing_slicing, reason = "`append_group_ranges` gives ranges within the rows it was given.")]
    pub fn group(&self, range: Range<usize>) -> SealedGroup<'_> { SealedGroup(&self.0[range]) }

    /// Any records, for a test of what the log does with records that are no frames.
    #[cfg(any(test, feature = "test-fixtures"))]
    pub fn raw(rows: Vec<(Lsn, Record)>) -> Self { Self(rows) }
}

impl Deref for SealedRows {
    type Target = [(Lsn, Record)];

    fn deref(&self) -> &Self::Target { &self.0 }
}

/// Sealed records one keeper append carries.
#[derive(Clone, Copy, Debug)]
pub struct SealedGroup<'a>(&'a [(Lsn, Record)]);

impl<'a> SealedGroup<'a> {
    /// The first position and the records, where the positions leave no gap.
    pub(crate) fn claim(self) -> Option<(Lsn, Claimed)> {
        claim_rows(self.0, Record::clone).map(|(at, records)| (at, Claimed(records)))
    }

    /// Any records, for a test of what the log does with records that are no frames.
    #[cfg(any(test, feature = "test-fixtures"))]
    pub fn raw(rows: &'a [(Lsn, Record)]) -> Self { Self(rows) }
}

impl Deref for SealedGroup<'_> {
    type Target = [(Lsn, Record)];

    fn deref(&self) -> &Self::Target { self.0 }
}

/// Sealed records at consecutive positions, as one keeper append sends them.
#[derive(Clone)]
pub(crate) struct Claimed(Vec<Record>);

impl Claimed {
    pub(crate) fn into_records(self) -> Vec<Record> { self.0 }

    #[cfg(any(test, feature = "test-fixtures"))]
    pub(crate) fn raw(records: Vec<Record>) -> Self { Self(records) }
}

impl Deref for Claimed {
    type Target = [Record];

    fn deref(&self) -> &[Record] { &self.0 }
}
