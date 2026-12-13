//! RTDB's versioned plaintext log records.

mod wire;

use reservation::ReservationRecord;
use rtdb_value::{error::{Anomaly, Result}, schema::{Schema, SchemaId}};

/// The base view of a continuing operation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Record {
    /// An entry with no operation section.
    Beacon,
    /// A critical operation. The bytes are the complete, canonical outer section payload.
    Extension { tag: u32, bytes: Vec<u8> },
}

impl Schema for Record {
    const NAME: &'static str = "rtdb.format.ShardOperation";
    const ID: SchemaId = SchemaId(*b"RTDB shard operation section v1\0");

    fn encode(&self) -> Result<Vec<u8>> {
        match self {
            Self::Beacon => Err(invalid("A Beacon carries no operation section")),
            Self::Extension { tag, bytes } if extension_tag(bytes)? == *tag => Ok(bytes.clone()),
            Self::Extension { .. } => Err(invalid("The operation tag disagrees with its payload")),
        }
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        Ok(Self::Extension { tag: extension_tag(bytes)?, bytes: bytes.to_vec() })
    }
}

/// The assigned tags of the durable operation family.
const PLACED_TAGS: &[u32] = &[47, 48, 49, 50, 52, 56, 57, 58, 60, 62, 63, 64, 65, 66, 67, 68, 71, 72, 73];

fn extension_tag(bytes: &[u8]) -> Result<u32> {
    use prost::encoding::{WireType, decode_key, decode_varint, encode_key, encode_varint};

    let mut payload = bytes;
    let (tag, wire) = decode_key(&mut payload).map_err(|error| invalid(error.to_string()))?;
    if tag == 59 {
        return Err(invalid("The log record carries a retired reservation event"));
    }
    if matches!(tag, 69 | 70) {
        return Err(invalid("The log record carries a retired C9 field"));
    }
    if !PLACED_TAGS.contains(&tag) || wire != WireType::LengthDelimited {
        return Err(invalid("The log record carries an unknown or invalid operation"));
    }
    let length = decode_varint(&mut payload).map_err(|error| invalid(error.to_string()))?;
    if usize::try_from(length).ok() != Some(payload.len()) {
        return Err(invalid("The log record must contain exactly one complete operation field"));
    }
    let mut prefix = Vec::new();
    encode_key(tag, wire, &mut prefix);
    encode_varint(length, &mut prefix);
    if !bytes.starts_with(&prefix) {
        return Err(invalid("Noncanonical operation field framing"));
    }
    Ok(tag)
}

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
    pub sections: Vec<rtdb_value::schema::Framed>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TransactionPayloadRef<'a> {
    pub payload: &'a [u8],
    pub sections: &'a [rtdb_value::schema::Framed],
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
    pub fn local_transaction(&self) -> Option<TransactionPayloadRef<'_>> {
        match self {
            Self::Commit { local, transactions } => local.map(|index| transactions[index].as_ref()),
            Self::Copy(local) => local.as_ref().map(TransactionPayload::as_ref),
            Self::None | Self::Structural { .. } => None,
        }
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
    fn validate_positioned_extension(&self, extension: &Record, header: &[u8], at: u64) -> Result<()>;
    fn project_extension(&self, extension: &Record) -> Result<RecordProjection>;
    fn receipt_extension_len(&self, bytes: &[u8]) -> Result<usize>;
    fn validate_receipt_extension(&self, bytes: &[u8], basis: u64) -> Result<()>;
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

    fn receipt_extension_len(&self, _: &[u8]) -> Result<usize> {
        Err(extension_unsupported())
    }

    fn validate_receipt_extension(&self, _: &[u8], _: u64) -> Result<()> {
        Err(extension_unsupported())
    }

    fn validate_positioned_extension(&self, _: &Record, _: &[u8], _: u64) -> Result<()> {
        Err(extension_unsupported())
    }
}

pub fn extension_unsupported() -> Anomaly {
    Anomaly::from_code(crate::errors::RECORD_EXTENSION_UNSUPPORTED, "The record requires an installed extension")
}

pub(crate) fn invalid(message: impl Into<String>) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_LOG_ENVELOPE, message)
}

#[cfg(test)]
mod tests;

pub mod reservation;
pub mod shard;
