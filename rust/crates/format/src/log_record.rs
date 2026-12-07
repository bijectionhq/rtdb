//! RTDB's versioned plaintext log records.

mod wire;

use rtdb_columnar::object_keys::ObjectId;

use prost::Message;
use crate::log_record::shard::{RecordScope, ShardRecord};
use rtdb_value::error::{Anomaly, Result};

const RECORD_HEADER: &[u8] = b"RTDBR\x02";

/// All fields measured in log positions are unsigned LSN values.
/// All wall-clock fields are UTC microseconds.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Record {
    /// One batch. Storage dependencies of the resolved transactions are enumerated in `objects`.
    Tx {
        payload: Vec<u8>,
        objects: Vec<ObjectId>,
    },
    /// Carries nothing of its own. A writer appends it when no other append follows its newest within β, so that
    /// append's keeper-witnessed interval folds into a signed entry's header.
    Beacon,
    /// A record kind reserved for a database of more than one stream, which a database of one stream never writes and
    /// refuses to replay.
    Shard(ShardRecord),
}

impl Record {
    /// Where the record's state lives once a database has more than one stream, derived from its kind alone: a
    /// keyed row or a definition every shard reads is global, and everything else belongs to its stream (SHARD-v1 §7).
    pub fn scope(&self) -> RecordScope {
        match self {
            Self::Tx { .. } | Self::Beacon => RecordScope::Stream,
            Self::Shard(record) => record.scope(),
        }
    }
}

impl Record {
    pub fn is_legacy_envelope(bytes: &[u8]) -> bool {
        bytes.starts_with(RECORD_HEADER)
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        Ok(wire::Record::from_log(self)?.map_or_else(Vec::new, |wire| encode(RECORD_HEADER, wire)))
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        // The empty entry advances only the recorded version and the witnessed bounds.
        if bytes.is_empty() {
            return Ok(Self::Beacon);
        }
        decode::<wire::Record>(RECORD_HEADER, bytes)?.try_into()
    }
}

fn encode(header: &[u8], wire: impl Message) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(header.len() + wire.encoded_len());
    bytes.extend_from_slice(header);
    wire.encode_raw(&mut bytes);
    bytes
}

fn decode<T: Message + Default>(header: &[u8], bytes: &[u8]) -> Result<T> {
    let payload = bytes
        .strip_prefix(header)
        .ok_or_else(|| invalid("Unknown log format or version"))?;
    T::decode(payload).map_err(|err| invalid(err.to_string()))
}

pub(crate) fn invalid(message: impl Into<String>) -> Anomaly {
    Anomaly::fault("rtdb.format/invalid-log-envelope", message)
}

#[cfg(test)]
mod tests;

pub mod shard;
