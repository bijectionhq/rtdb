//! RTDB's versioned plaintext log records.

mod wire;

use reservation::ReservationRecord;
use crate::log_record::shard::{RecordScope, ShardRecord};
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

/// The interpreted records of a continuing log entry.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ContinuingRecord {
    Beacon,
    /// A durable event carried only in the dedicated turn edit section.
    Reservation(ReservationRecord),
    Shard(ShardRecord),
}

impl ContinuingRecord {
    pub fn scope(&self) -> RecordScope {
        match self {
            Self::Beacon => RecordScope::Stream,
            Self::Reservation(_) => RecordScope::Global,
            Self::Shard(record) => record.scope(),
        }
    }
}

/// Interpretation of one opaque operation, installed by the stream's runtime.
pub trait RecordCodec: Send + Sync {
    fn encode(&self, record: &ShardRecord) -> Result<Record>;
    fn open(&self, record: &Record) -> Result<ShardRecord>;
}

pub struct AlignedRecordFacts;

impl RecordCodec for AlignedRecordFacts {
    fn encode(&self, _: &ShardRecord) -> Result<Record> {
        Err(extension_unsupported())
    }

    fn open(&self, _: &Record) -> Result<ShardRecord> {
        Err(extension_unsupported())
    }
}


/// A validated operation's effects as needed by record-independent consumers.
#[derive(Debug)]
pub enum RecordProjection<'a> {
    /// No row writes, advancing placement, or local share.
    None,
    /// Commits independently of transaction effects.
    Structural { visible: bool },
    /// A coordinator decision and the nonempty shares it commits.
    Commit { local: Option<shard::ShareRef<'a>>, shares: Vec<shard::ShareRef<'a>> },
    /// An installed copy, with a share only if it carries writes.
    Copy(Option<shard::ShareRef<'a>>),
}

impl<'a> RecordProjection<'a> {
    pub fn local_share(&self) -> Option<shard::ShareRef<'a>> {
        match self {
            Self::Commit { local, .. } | Self::Copy(local) => *local,
            Self::None | Self::Structural { .. } => None,
        }
    }

    pub fn shares(&self) -> &[shard::ShareRef<'a>] {
        match self {
            Self::Commit { shares, .. } => shares,
            Self::Copy(share) => share.as_slice(),
            Self::None | Self::Structural { .. } => &[],
        }
    }
}

/// Record facts for base consumers. An extension is opened and projected by the same installed implementation.
pub trait RecordFacts: RecordCodec {
    fn placed_projection<'a>(&self, record: &'a ShardRecord) -> Result<RecordProjection<'a>>;
}

/// Reservations remain in their separate edit section and have no operation projection.
pub fn record_projection<'a>(record: &'a ContinuingRecord, facts: &dyn RecordFacts) -> Result<RecordProjection<'a>> {
    match record {
        ContinuingRecord::Beacon | ContinuingRecord::Reservation(_) => Ok(RecordProjection::None),
        ContinuingRecord::Shard(extension) => facts.placed_projection(extension),
    }
}

impl RecordFacts for AlignedRecordFacts {
    fn placed_projection<'a>(&self, _: &'a ShardRecord) -> Result<RecordProjection<'a>> {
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
