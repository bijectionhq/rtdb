//! What a sharded run leaves for the laws to check: home's stage-1 log, each client's submissions and acknowledgements,
//! the fresh reads it made, and the state each live shard applied.
//!
//! A log record keeps the frame header bytes it was appended with; [`LogRecord::coordinates`] decodes them, so every
//! check reads a frame's stream, epochs and version back through the v3 header (SHARD-v1 §11 F2).

use std::collections::BTreeMap;

use logkeeper_contract::Lsn;
use rtdb_format::log_record::shard::ShardId;
use rtdb_log::frame_header::{ContinuingHeader, ContinuingTime, FrameCoordinates, FrameHeader, FrameStream};
use rtdb_value::error::{Anomaly, Result};
use rtdb_value::coord::Version;
use rtdb_value::timestamp::Timestamp;

use super::placement::{Owner, Span, Unit};
use super::workload::{Results, State, Txn, TxnId};

/// One record of home's log.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogRecord {
    pub lsn: Lsn,
    /// The encoded v3 frame header the record was appended with.
    pub header: Vec<u8>,
    pub body: Body,
    /// The harness step the record was appended at.
    pub step: u64,
}

/// What a record says.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Body {
    /// A home writer took the log under `home_epoch` (its seal).
    Seal { home_epoch: u64 },
    /// A global record (V6): from this record's version, every span of `spans` belongs to `owner`.
    Place { spans: Vec<Span>, owner: Owner },
    /// A shard's transaction, granted at the frame's version and `time` under `(epoch, home_epoch)`.
    Tx { shard: ShardId, epoch: u64, home_epoch: u64, time: i64, txn: Txn },
    /// A frame of `shard`'s stream under `(epoch, home_epoch)` that holds no transaction of the workload: an `Adopted`,
    /// say, or another global record than a `Place`. It takes its stream's next version (V1) under current epochs
    /// (V9), and folds nothing.
    Marker { shard: ShardId, epoch: u64, home_epoch: u64 },
}

impl LogRecord {
    /// The record's coordinates as its header carries them.
    pub fn coordinates(&self) -> Result<FrameCoordinates> {
        Ok(FrameHeader::decode(&self.header)?.coordinates())
    }

    /// The record's version, read back through its header.
    pub fn version(&self) -> Result<Version> {
        self.coordinates()?.version(self.lsn)
    }

    /// The shard whose stream the record belongs to: home for its seals and global records.
    pub fn stream(&self) -> ShardId {
        match &self.body {
            Body::Seal { .. } | Body::Place { .. } => ShardId::HOME,
            Body::Tx { shard, .. } | Body::Marker { shard, .. } => *shard,
        }
    }

    /// A record of the runtime's log at `lsn`, under the coordinates its frame was appended with, which it keeps as an
    /// encoded header like every record the harness writes.
    pub fn appended(lsn: Lsn, coordinates: FrameCoordinates, body: Body, step: u64) -> Result<Self> {
        let time = match &body {
            Body::Tx { time, .. } => ContinuingTime::Committed(Timestamp(*time)),
            Body::Seal { .. } | Body::Place { .. } | Body::Marker { .. } => ContinuingTime::Untimed,
        };
        let header = continuing(time, coordinates).encode()?;
        Ok(Self { lsn, header, body, step })
    }

    /// The header a record at `lsn` with `version` carries: home's stream for home's records, the shard's with its
    /// epochs otherwise, and the version as a signed offset from the log position: a frame appended after a later
    /// version of another stream lands above its own.
    pub fn header_for(lsn: Lsn, version: Version, body: &Body) -> Result<Vec<u8>> {
        let offset = i64::try_from(i128::from(version.0) - i128::from(lsn.0)).map_err(|_| Anomaly::from_code(
            crate::multi::shard::errors::testkit::VERSION_UNMAPPED, format!("version {} cannot be carried at log position {}", version.0, lsn.0),
        ))?;
        let (time, stream) = match body {
            Body::Seal { .. } | Body::Place { .. } => (ContinuingTime::Untimed, FrameStream::Home),
            Body::Tx { shard, epoch, home_epoch, time, .. } =>
                (ContinuingTime::Committed(Timestamp(*time)), shard_stream(*shard, *epoch, *home_epoch)),
            Body::Marker { shard, epoch, home_epoch } => (ContinuingTime::Untimed, shard_stream(*shard, *epoch, *home_epoch)),
        };
        continuing(time, FrameCoordinates { stream, offset, ordinal: 0 }).encode()
    }
}

/// A continuing frame's header at `coordinates` with `time` (a committed transaction's, or none for a control frame),
/// with a zero hiding digest: the model seals no payload.
fn continuing(time: ContinuingTime, coordinates: FrameCoordinates) -> FrameHeader {
    FrameHeader::Continuing(ContinuingHeader { time, coordinates, digest: [0; 32], restore_digest: None })
}

/// Home's stream for home, the shard's with its epochs otherwise.
fn shard_stream(shard: ShardId, epoch: u64, home_epoch: u64) -> FrameStream {
    match std::num::NonZeroU32::new(shard.0) {
        None => FrameStream::Home,
        Some(shard) => FrameStream::Shard { shard, epoch, home_epoch },
    }
}

/// A client's acknowledgement.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Ack {
    pub txn: TxnId,
    pub version: Version,
    pub results: Results,
    pub step: u64,
}

/// A fresh read over every shard at version `version` (SHARD-v1 §4), made once each shard was complete through it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Read {
    pub version: Version,
    pub state: State,
    pub step: u64,
}

/// A live shard's applied state at the end of the run, over the units it owns.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Applied {
    pub shard: ShardId,
    pub epoch: u64,
    pub units: Vec<Unit>,
    pub state: State,
    /// Whether only `state`'s rows were read: the runtime recorder reads a writer's rows through its head, not its
    /// receipts, so L-Serial compares the rows alone.
    pub rows_only: bool,
}

/// A whole run.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct History {
    pub shards: u32,
    pub log: Vec<LogRecord>,
    /// The home epochs seated outside the log, each from the log position it was seated at, in order: the runtime's
    /// home writer takes its epoch from Logkeeper's seal rather than by a record of its log, where the harness writes
    /// a [`Body::Seal`].
    pub seals: Vec<(Lsn, u64)>,
    /// The step each transaction was first submitted at.
    pub submitted: BTreeMap<TxnId, u64>,
    pub acks: Vec<Ack>,
    pub reads: Vec<Read>,
    pub applied: Vec<Applied>,
    /// Faults the harness injected, for the failure report.
    pub faults: Vec<String>,
}
