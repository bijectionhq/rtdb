//! RTDB's versioned plaintext log records.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod operation;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod record_step;
mod wire;

use record_step::Refusal;
use reservation::ReservationRecord;
use rtdb_storage_encoding::schema::{Schema, SchemaId};
use rtdb_value::error::{Anomaly, Result};

/// The base view of a continuing operation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Record {
    /// An entry with no operation section.
    Beacon,
    /// A critical operation. The bytes are the complete, canonical outer section payload.
    Extension { tag: u32, bytes: Vec<u8> },
}

impl Record {
    /// The stated tag and the payload. A Beacon has neither.
    fn operation(&self) -> Option<(u32, &[u8])> {
        match self {
            Self::Beacon => None,
            Self::Extension { tag, bytes } => Some((*tag, bytes.as_slice())),
        }
    }
}

impl Schema for Record {
    const NAME: &'static str = "rtdb.format.ShardOperation";
    const ID: SchemaId = SchemaId(*b"RTDB shard operation section v1\0");

    fn encode(&self) -> Result<Vec<u8>> {
        let (tag, bytes) = record_step::operation(self.operation()).map_err(refused)?;
        record_step::agrees(tag, extension_tag(bytes)?).map_err(refused)?;
        Ok(bytes.to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        Ok(Self::Extension { tag: extension_tag(bytes)?, bytes: bytes.to_vec() })
    }
}

/// The tag of an operation whose framing is complete and canonical.
fn extension_tag(bytes: &[u8]) -> Result<u32> { operation::tag_of(bytes).map_err(|why| invalid(why.reason())) }

/// The base view of a continuing log entry.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ContinuingRecord {
    Beacon,
    /// A durable event carried only in the dedicated turn edit section.
    Reservation(ReservationRecord),
    Extension(Record),
}

/// A transaction batch and its accompanying sections, as supplied by a record interpreter.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TransactionPayload {
    pub payload: Vec<u8>,
    pub sections: Vec<rtdb_storage_encoding::schema::Framed>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TransactionPayloadRef<'a> {
    pub payload: &'a [u8],
    pub sections: &'a [rtdb_storage_encoding::schema::Framed],
}

impl TransactionPayload {
    pub fn as_ref(&self) -> TransactionPayloadRef<'_> {
        TransactionPayloadRef { payload: &self.payload, sections: &self.sections }
    }
}

impl TransactionPayloadRef<'_> {
    pub fn into_owned(self) -> TransactionPayload {
        TransactionPayload { payload: self.payload.to_vec(), sections: self.sections.to_vec() }
    }
}

/// A validated operation's effects as needed by record-independent consumers.
#[derive(Debug)]
pub enum RecordProjection {
    None,
    Structural { visible: bool },
    Commit { local: Option<usize>, transactions: Vec<TransactionPayload> },
    Copy(Option<TransactionPayload>),
}

impl RecordProjection {
    /// Refuses a commit whose `local` names no transaction of it.
    pub fn local_transaction(&self) -> Result<Option<TransactionPayloadRef<'_>>> {
        Ok(match self {
            Self::Commit { local, transactions } => {
                record_step::local_of(transactions, *local).map_err(refused)?.map(TransactionPayload::as_ref)
            }
            Self::Copy(local) => local.as_ref().map(TransactionPayload::as_ref),
            Self::None | Self::Structural { .. } => None,
        })
    }

    pub fn transactions(&self) -> &[TransactionPayload] {
        match self {
            Self::Commit { transactions, .. } => transactions,
            Self::Copy(transaction) => transaction.as_slice(),
            Self::None | Self::Structural { .. } => &[],
        }
    }
}

/// Interprets opaque operations for base consumers using the installed runtime.
pub trait RecordFacts: Send + Sync {
    /// Refuses a critical operation before positioned admission if its interpreter is absent.
    fn require_extension(&self) -> Result<()>;
    /// Checks the operation at its retained frame's position using the original header bytes.
    fn project_extension(&self, extension: &Record) -> Result<RecordProjection>;
}

/// Reservations are folded from their dedicated edit and have no operation projection.
pub fn record_projection(record: &ContinuingRecord, facts: &dyn RecordFacts) -> Result<RecordProjection> {
    match record {
        ContinuingRecord::Beacon | ContinuingRecord::Reservation(_) => Ok(RecordProjection::None),
        ContinuingRecord::Extension(extension) => facts.project_extension(extension),
    }
}

pub struct AlignedRecordFacts;

impl RecordFacts for AlignedRecordFacts {
    fn require_extension(&self) -> Result<()> {
        Err(extension_unsupported())
    }

    fn project_extension(&self, _: &Record) -> Result<RecordProjection> {
        Err(extension_unsupported())
    }
}

pub fn extension_unsupported() -> Anomaly {
    Anomaly::from_code(crate::errors::RECORD_EXTENSION_UNSUPPORTED, "The record requires an installed extension")
}

pub(crate) fn invalid(message: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_LOG_ENVELOPE, message)
}

fn reason(refusal: Refusal) -> &'static str {
    match refusal {
        Refusal::Beacon => "A Beacon carries no operation section",
        Refusal::Tag => "The operation tag disagrees with its payload",
        Refusal::Local => "A commit names a local transaction that it does not hold",
    }
}

fn refused(refusal: Refusal) -> Anomaly { invalid(reason(refusal)) }

#[cfg(test)]
mod tests;

pub mod reservation;
pub mod scope;
