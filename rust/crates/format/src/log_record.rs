//! RTDB's versioned plaintext log records.

mod wire;

use crate::catalog::entry::DroppedSketches;
use rtdb_columnar::object_keys::ObjectId;

use prost::Message;
use crate::log_record::shard::{RecordScope, ShardRecord};
use {rtdb_value::{error::{Anomaly, Result}, coord::Version}, rtdb_budget::kernel};

use crate::PublishRecord;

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
    /// Files a flush or a compaction added to one table's catalog, with each output's catalog descriptor.
    Publish(PublishRecord),
    /// A catalog root covering every position through `through`.
    RootPublish(kernel::RootPublish),
    /// Files garbage collection deleted.
    Removed {
        names: Vec<kernel::ObjectName>,
    },
    /// A flush cut froze the live rows through the transaction at version `through_tx` and the fold at the record before this one,
    /// the committed tip `T` the cut's root covers: later rows go to a new live segment, and the cut's `Publish` records
    /// and its `RootPublish` through `T` follow. `seal` is the cutting writer's committed seal over `T`, a batch end of
    /// its own segment, from which any later writer builds the root's checkpoint.
    FlushCut {
        through_tx: Version,
        seal: [u8; BATCH_SEAL_BYTES],
    },
    /// Carries nothing of its own. A writer appends it when no other append follows its newest within β, so that
    /// append's keeper-witnessed interval folds into a signed entry's header.
    Beacon,
    /// Each table's column sketches are dropped here, for the erases another database of the lineage issued at or
    /// below `through`: from this position every replica's catalog holds none of the sketches it held before.
    SketchesDropped {
        tables: Vec<DroppedSketches>,
    },
    /// A record kind reserved for a database of more than one stream, which a database of one stream never writes and
    /// refuses to replay.
    Shard(ShardRecord),
}

/// The bytes of a [`Record::FlushCut`]'s seal: Logkeeper's batch seal, `last ‖ previous_last ‖ previous ‖ chain ‖ commit ‖
/// signature`.
pub const BATCH_SEAL_BYTES: usize = 8 + 8 + 32 + 32 + 32 + 8 + 64;

impl Record {
    /// The `Publish` record of `publication`, whose outputs the descriptors `outputs` name, in order.
    pub fn publish(publication: &kernel::Publication, outputs: Vec<crate::log::proto::publication::File>) -> Result<Self> {
        PublishRecord::new(publication, outputs).map(Self::Publish)
    }

    /// The `Publish` record adding derived files to live tries: see `crate::derived_publication`.
    pub fn derived(table_oid: u32, base: Version,
        derivations: Vec<(kernel::ObjectName, Vec<crate::log::proto::publication::DerivedFile>)>) -> Result<Self>
    {
        crate::derived_publication(table_oid, base, derivations).map(Self::Publish)
    }

    /// Where the record's state lives once a database has more than one stream, derived from its kind alone: a
    /// keyed row or a definition every shard reads is global, and everything else belongs to its stream (SHARD-v1 §7).
    pub fn scope(&self) -> RecordScope {
        match self {
            // Rows, their catalog, their stores' purges and their writer's own terminals and beacons belong to the
            // stream that owns the rows.
            Self::Tx { .. } | Self::Publish(_) | Self::RootPublish(_) | Self::Removed { .. } | Self::FlushCut { .. }
            | Self::SketchesDropped { .. } | Self::Beacon => RecordScope::Stream,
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

#[cfg(test)]
mod fuzz;

pub mod shard;
