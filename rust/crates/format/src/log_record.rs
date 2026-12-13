//! RTDB's versioned plaintext log records.

mod wire;

use prost::Message;
use reservation::ReservationRecord;
use crate::log_record::shard::{RecordScope, ShardRecord};
use rtdb_value::{error::{Anomaly, Result}, schema::{Framed, Schema, SchemaId, behind_schema}};

const RECORD_HEADER: &[u8] = b"RTDBS\x01";

/// All fields measured in log positions are unsigned LSN values.
/// All wall-clock fields are UTC microseconds.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Record {
    /// Carries nothing of its own. A writer appends it when no other append follows its newest within β, so that
    /// append's keeper-witnessed interval folds into a signed entry's header.
    Beacon,
    /// A durable event of the base reservation book.
    Reservation(ReservationRecord),
    /// A record kind reserved for a database of more than one stream, which a database of one stream never writes and
    /// refuses to replay.
    Shard(ShardRecord),
}

impl Record {
    /// Where the record's state lives once a database has more than one stream, derived from its kind alone: a
    /// keyed row or a definition every shard reads is global, and everything else belongs to its stream (SHARD-v1 §7).
    pub fn scope(&self) -> RecordScope {
        match self {
            Self::Beacon => RecordScope::Stream,
            Self::Reservation(_) => RecordScope::Global,
            Self::Shard(record) => record.scope(),
        }
    }
}

impl Record {
    pub fn encode(&self) -> Result<Vec<u8>> {
        Ok(wire::Record::from_log(self)?.map_or_else(Vec::new, |wire| encode(RECORD_HEADER, wire)))
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        // The empty entry advances only the recorded version and the witnessed bounds.
        if bytes.is_empty() {
            return Ok(Self::Beacon);
        }
        let payload = bytes.strip_prefix(RECORD_HEADER).ok_or_else(|| invalid("Unknown log format or version"))?;
        wire::Record::decode_live(payload)?.try_into()
    }
}

impl Schema for Record {
    const NAME: &'static str = "rtdb.format.ShardOperation";
    const ID: SchemaId = SchemaId(*b"RTDB shard operation section v1\0");

    fn encode(&self) -> Result<Vec<u8>> {
        wire::Record::from_log(self)?.map(|wire| wire.encode_to_vec())
            .ok_or_else(|| invalid("A Beacon carries no operation section"))
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let wire = wire::Record::decode_live(bytes)?;
        let record = Self::try_from(wire)?;
        if Schema::encode(&record)? != bytes { return Err(invalid("Noncanonical shard operation")); }
        Ok(record)
    }
}

/// Classification used only by the placed Xact cutover scan.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum XactCutoverScan {
    Ready,
    Decision { coordinator: shard::ShardId, v: u64 },
    KindAbsent { coordinator: shard::ShardId, v: u64 },
    Mark { through: u64, last_grant: shard::LastGrant },
    ScopedGrant { coordinator: shard::ShardId, v: u64, marked: u64 },
    Adopted { from: shard::ShardId, copied: Vec<Vec<u8>> },
    Placement(Box<ShardRecord>),
}

impl ShardRecord {
    /// Classify one operation section without returning a legacy Xact to a replay reader.
    pub fn scan_xact_cutover(section: &Framed) -> Result<XactCutoverScan> {
        if section.family() != Record::NAME {
            return Err(Anomaly::from_code(rtdb_value::errors::WRONG_FAMILY, "The Xact cutover scan expects a shard operation"));
        }
        if !Record::reads(section.schema()) {
            return Err(behind_schema(section.family(), section.schema()));
        }
        let bytes = section.bytes();
        let wire = wire::Record::decode_live(bytes)?;
        if wire.encode_to_vec() != bytes {
            return Err(invalid("Noncanonical shard operation at the Xact cutover"));
        }
        wire.scan_xact_cutover()
    }
}

fn encode(header: &[u8], wire: impl Message) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(header.len() + wire.encoded_len());
    bytes.extend_from_slice(header);
    wire.encode_raw(&mut bytes);
    bytes
}

pub(crate) fn invalid(message: impl Into<String>) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_LOG_ENVELOPE, message)
}

#[cfg(test)]
mod tests;

pub mod reservation;
pub mod shard;
