//! What a sharded run leaves for the laws to check: the merge of every shard's own database in the order the frames
//! landed (SHARD-v2 §2: one database per shard, home included), each client's submissions and acknowledgements, the fresh
//! reads it made, the events the v2 laws read (grants, holds, registrations, reports, gating globals), and the state each
//! live shard applied.
//!
//! A log record keeps the frame header bytes it was appended with; [`LogRecord::coordinates`] decodes them, so every
//! check reads a frame's stream, epochs and version back through the v3 header (SHARD-v1 §11 F2).

use std::collections::BTreeMap;

use logkeeper_contract::Lsn;
use rtdb_format::log_record::shard::{ShardId, XactOutcome};
use rtdb_history::frame_header::{ContinuingHeader, ContinuingTime, FrameCoordinates, FrameHeader, FrameStream};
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
    /// The model step the record was appended at.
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
    /// SHARD-v2 §4 X3: the coordinator's one record of the cross-shard transaction granted `v` (the record's version),
    /// on the coordinator's stream. Its becoming durable is the commit point (X7). `participants` are the shards other
    /// than the coordinator whose copy it owes.
    Xact { shard: ShardId, epoch: u64, home_epoch: u64, time: i64, outcome: XactOutcome, participants: Vec<ShardId>, txn: Txn },
    /// SHARD-v2 §4 X4: a participant's copy of the decision of the transaction granted `(v, v + 1)`, at `v` (the record's
    /// version), on its own stream.
    Copy { shard: ShardId, epoch: u64, home_epoch: u64, kind: CopyOf },
    /// SHARD-v2 §3: home's completeness record, at its own version `w`. A delta lists the shards whose last grant
    /// changed, a full Mark lists every shard.
    Mark { home_epoch: u64, lease_v: Version, full: bool, last_grant: Vec<(ShardId, Version)> },
    /// SHARD-v2 §5: a gating global of home's stream.
    Global { home_epoch: u64, kind: GlobalKind },
    /// A frame of `shard`'s stream under `(epoch, home_epoch)` that holds no transaction of the workload: an `Adopted`,
    /// say, or a `Prepare`. It takes its stream's next version (V1) under current epochs (V9), and folds nothing.
    Control { shard: ShardId, epoch: u64, home_epoch: u64 },
}

/// What a participant's copy holds (SHARD-v2 §4 X4, X7).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CopyOf {
    Xact,
    Refuse,
    Void,
}

/// The visible kind of a gating global (SHARD-v2 §5): a `Place` between two shards gates those two, an erase gates every
/// shard other than home.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GlobalKind {
    Place { from: ShardId, to: ShardId },
    Erase,
}

/// A grant a shard accepted (SHARD-v2 §1, §7).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GrantEvent {
    pub home_epoch: u64,
    pub shard: ShardId,
    pub version: Version,
    pub step: u64,
}

/// A grant home delayed because a gating global armed against the shard (V6').
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GateRefusal {
    pub shard: ShardId,
    pub vg: Version,
    pub kind: GlobalKind,
    pub step: u64,
}

/// The sequencer's grant of a cross-shard transaction `(version, version + 1)` (X1): the coordinator and the predicted
/// participants.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct XactGrant {
    pub version: Version,
    /// The home epoch that granted it.
    pub home_epoch: u64,
    pub coordinator: ShardId,
    pub participants: Vec<ShardId>,
    pub step: u64,
}

/// A frame of `shard` at `version` that was resolved over the result of the cross-shard transaction granted `on` while that
/// transaction was still held (X4): its copy is at `on` on the same stream, and the frame stays valid only if the `Xact`
/// is durable at or below the installed end of its coordinator's stream (SHARD-v2 §7 condition 5).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Dependent {
    pub shard: ShardId,
    pub version: Version,
    pub coordinator: ShardId,
    pub on: Version,
    pub step: u64,
}

/// A participant's acknowledgement of the hold at `version` reached home (X1).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HoldAcked {
    pub shard: ShardId,
    pub version: Version,
    pub step: u64,
}

/// A shard registered `home_epoch`, or was failed over under it (SHARD-v2 §7).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Registration {
    pub home_epoch: u64,
    pub shard: ShardId,
    pub failed_over: bool,
    pub step: u64,
}

/// A reader reported `shards` complete through `version` (V5').
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Report {
    pub version: Version,
    pub shards: Vec<ShardId>,
    pub step: u64,
}

/// How a gating global ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GlobalEnd {
    /// Its record is durable in home's stream.
    Committed,
    /// A resumed home read home's installed end and found no such record: it never lands.
    Abandoned,
}

/// A gating global granted `vg`, the shards it reaches, and when it ended (SHARD-v2 §5, §7 condition 4).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GlobalEvent {
    pub vg: Version,
    pub kind: GlobalKind,
    pub reach: Vec<ShardId>,
    pub assigned: u64,
    pub ended: Option<(u64, GlobalEnd)>,
}

/// A shard applied the global at `vg` (an erase) before its next grant.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GlobalApplied {
    pub shard: ShardId,
    pub vg: Version,
    pub step: u64,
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
            Body::Seal { .. } | Body::Place { .. } | Body::Mark { .. } | Body::Global { .. } => ShardId::HOME,
            Body::Tx { shard, .. } | Body::Xact { shard, .. } | Body::Copy { shard, .. } | Body::Control { shard, .. } => *shard,
        }
    }

    /// A record of the runtime's log at `lsn`, under the coordinates its frame was appended with, which it keeps as an
    /// encoded header like every record the protocol model writes.
    pub fn appended(lsn: Lsn, coordinates: FrameCoordinates, body: Body, step: u64) -> Result<Self> {
        let time = match &body {
            Body::Tx { time, .. } | Body::Xact { time, .. } => ContinuingTime::Committed(Timestamp(*time)),
            Body::Seal { .. } | Body::Place { .. } | Body::Mark { .. } | Body::Global { .. } | Body::Copy { .. } | Body::Control { .. } => ContinuingTime::Untimed,
        };
        let header = continuing(time, coordinates).encode()?;
        Ok(Self { lsn, header, body, step })
    }

    /// The header a record at `lsn` with `version` carries: home's stream for home's records, the shard's with its
    /// epochs otherwise, and the version as a signed offset from the log position: a frame appended after a later
    /// version of another stream lands above its own.
    pub fn header_for(lsn: Lsn, version: Version, body: &Body) -> Result<Vec<u8>> {
        let offset = i64::try_from(i128::from(version.0) - i128::from(lsn.0)).map_err(|_| Anomaly::from_code(
            crate::errors::testkit::VERSION_UNMAPPED, format!("version {} cannot be carried at log position {}", version.0, lsn.0),
        ))?;
        let (time, stream) = match body {
            Body::Seal { .. } | Body::Place { .. } | Body::Mark { .. } | Body::Global { .. } => (ContinuingTime::Untimed, FrameStream::Home),
            Body::Tx { shard, epoch, home_epoch, time, .. } | Body::Xact { shard, epoch, home_epoch, time, .. } =>
                (ContinuingTime::Committed(Timestamp(*time)), shard_stream(*shard, *epoch, *home_epoch)),
            Body::Copy { shard, epoch, home_epoch, .. } | Body::Control { shard, epoch, home_epoch } =>
                (ContinuingTime::Untimed, shard_stream(*shard, *epoch, *home_epoch)),
        };
        continuing(time, FrameCoordinates { stream, offset, ordinal: 0 }).encode()
    }
}

/// A continuing frame's header at `coordinates` with `time` (a committed transaction's, or none for a control frame),
/// with a zero hiding digest: the model seals no payload.
fn continuing(time: ContinuingTime, coordinates: FrameCoordinates) -> FrameHeader {
    FrameHeader::Continuing(ContinuingHeader { segment: logkeeper_contract::SegmentId(0), idle_rounds: Vec::new(), tenancy: None, time, coordinates, digest: [0; 32], placed: false, commitment: None })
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
    /// home writer takes its epoch from Logkeeper's seal rather than by a record of its log, where the protocol model writes
    /// a [`Body::Seal`].
    pub seals: Vec<(Lsn, u64)>,
    /// The step each transaction was first submitted at.
    pub submitted: BTreeMap<TxnId, u64>,
    pub acks: Vec<Ack>,
    pub reads: Vec<Read>,
    pub applied: Vec<Applied>,
    /// The grants shards accepted, in order (V6', V9').
    pub grants: Vec<GrantEvent>,
    /// The grants home delayed behind a gating global (V6').
    pub gate_refusals: Vec<GateRefusal>,
    /// The cross-shard transactions the sequencer granted (V7').
    pub xacts: Vec<XactGrant>,
    /// The frames that were resolved over a held `Xact` (V7', V9' condition 5).
    pub dependents: Vec<Dependent>,
    /// The hold acknowledgements home received (V7' X1).
    pub hold_acks: Vec<HoldAcked>,
    /// Each shard's registration of each home epoch, or its failover (V9').
    pub registrations: Vec<Registration>,
    /// Shard epochs seated outside the log, each from the log position it was seated at (a shard's failover is a head
    /// CAS of its own database, not a record of home's).
    pub fences: Vec<(Lsn, ShardId, u64)>,
    /// What readers reported complete (V5').
    pub reports: Vec<Report>,
    /// The gating globals home granted (V6', SHARD-v2 §7 condition 4).
    pub globals: Vec<GlobalEvent>,
    /// The globals shards applied (V6').
    pub global_applied: Vec<GlobalApplied>,
    /// Faults the run injected, for the failure report.
    pub faults: Vec<String>,
}
