//! What a sharded run leaves for the laws to check: home's stage-1 log, each client's submissions and acknowledgements,
//! the fresh reads it made, and the state each live shard applied.
//!
//! A log record keeps the frame header bytes it was appended with; [`LogRecord::coordinates`] decodes them, so every
//! check reads a frame's stream, epochs and version back through the v3 header (SHARD-v1 §11 F2).

use std::collections::BTreeMap;

use logkeeper_contract::Lsn;
use rtdb_format::log_record::shard::ShardId;
use rtdb_log::frame_header::{FrameCoordinates, FrameHeader, FrameKind, FrameStream};
use rtdb_value::error::{Anomaly, Result};
use rtdb_value::position::Version;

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
    /// A global record (V6): from this record's version, `span` belongs to `owner`.
    Place { span: Span, owner: Owner },
    /// A shard's transaction, granted at the frame's version and `time` under `(epoch, home_epoch)`.
    Tx { shard: ShardId, epoch: u64, home_epoch: u64, time: i64, txn: Txn },
}

impl LogRecord {
    /// The record's coordinates as its header carries them.
    pub fn coordinates(&self) -> Result<FrameCoordinates> {
        Ok(FrameHeader::decode(&self.header)?.coordinates)
    }

    /// The record's version, read back through its header.
    pub fn version(&self) -> Result<Version> {
        self.coordinates()?.version(self.lsn)
    }

    /// The shard whose stream the record belongs to: home for its seals and global records.
    pub fn stream(&self) -> ShardId {
        match &self.body {
            Body::Seal { .. } | Body::Place { .. } => ShardId::HOME,
            Body::Tx { shard, .. } => *shard,
        }
    }

    /// The header a record at `lsn` with `version` carries: home's stream for home's records, the shard's with its
    /// epochs otherwise, and the version as a signed offset from the log position: a frame appended after a later
    /// version of another stream lands above its own.
    pub fn header_for(lsn: Lsn, version: Version, body: &Body) -> Result<Vec<u8>> {
        let offset = i64::try_from(i128::from(version.0) - i128::from(lsn.0)).map_err(|_| Anomaly::fault(
            "rtdb.shard-testkit/version-unmapped", format!("version {} cannot be carried at log position {}", version.0, lsn.0),
        ))?;
        let (kind, recorded_micros, stream) = match body {
            Body::Seal { .. } | Body::Place { .. } => (FrameKind::Control, 0, FrameStream::Home),
            Body::Tx { shard, epoch, home_epoch, time, .. } => {
                let stream = match std::num::NonZeroU32::new(shard.0) {
                    None => FrameStream::Home,
                    Some(shard) => FrameStream::Shard { shard, epoch: *epoch, home_epoch: *home_epoch },
                };
                (FrameKind::Batch, *time, stream)
            }
        };
        let header = FrameHeader {
            recorded_micros, kind, coordinates: FrameCoordinates { stream, offset, ordinal: 0 }, digest: [0; 32], birth: None,
        };
        header.encode()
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
}

/// A whole run.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct History {
    pub shards: u32,
    pub log: Vec<LogRecord>,
    /// The step each transaction was first submitted at.
    pub submitted: BTreeMap<TxnId, u64>,
    pub acks: Vec<Ack>,
    pub reads: Vec<Read>,
    pub applied: Vec<Applied>,
    /// Faults the harness injected, for the failure report.
    pub faults: Vec<String>,
}
