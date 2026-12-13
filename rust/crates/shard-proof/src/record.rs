//! The placed codec of the critical operation family.

mod wire;

use prost::Message;
use rtdb_format::log_record::{Record, RecordCodec, shard::{ShardId, ShardRecord, LastGrant}};
use rtdb_value::{error::{Anomaly, Result}, schema::{Framed, Schema, behind_schema}};

pub struct PlacedRecordCodec;

impl RecordCodec for PlacedRecordCodec {
    fn encode(&self, record: &ShardRecord) -> Result<Record> {
        Record::try_decode(&wire::Record::from_shard(record)?.encode_to_vec())
    }

    fn open(&self, operation: &Record) -> Result<ShardRecord> {
        let Record::Extension { .. } = operation else {
            return Err(invalid("A Beacon carries no operation section"));
        };
        let bytes = Schema::encode(operation)?;
        let record = ShardRecord::try_from(wire::Record::decode_live(&bytes)?)?;
        if wire::Record::from_shard(&record)?.encode_to_vec() != bytes {
            return Err(invalid("Noncanonical shard operation"));
        }
        Ok(record)
    }
}

/// Classification used only by the placed Xact cutover scan.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum XactCutoverScan {
    Ready,
    Decision { coordinator: ShardId, v: u64 },
    KindAbsent { coordinator: ShardId, v: u64 },
    Mark { through: u64, last_grant: LastGrant },
    ScopedGrant { coordinator: ShardId, v: u64, marked: u64 },
    Adopted { from: ShardId, copied: Vec<Vec<u8>> },
    Placement(Box<ShardRecord>),
}

/// Classify one operation section without returning a legacy Xact to a replay reader.
pub fn scan_xact_cutover(section: &Framed) -> Result<XactCutoverScan> {
    if section.family() != Record::NAME {
        return Err(Anomaly::from_code(rtdb_value::errors::WRONG_FAMILY, "The Xact cutover scan expects a shard operation"));
    }
    if !Record::reads(section.schema()) {
        return Err(behind_schema(section.family(), section.schema()));
    }
    let bytes = section.bytes();
    Record::try_decode(bytes)?;
    let wire = wire::Record::decode_live(bytes)?;
    if wire.encode_to_vec() != bytes {
        return Err(invalid("Noncanonical shard operation at the Xact cutover"));
    }
    wire.scan_xact_cutover()
}

fn invalid(message: impl Into<String>) -> Anomaly {
    Anomaly::from_code(rtdb_format::errors::INVALID_LOG_ENVELOPE, message)
}

#[cfg(test)]
mod tests;
