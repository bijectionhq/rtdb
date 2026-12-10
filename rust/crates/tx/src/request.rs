//! The closed set of kernel requests admitted at the database's ordering point.

use std::collections::BTreeSet;
use std::time::Duration;

use rtdb_source_state::Reinstated;
pub use rtdb_fold_persisted::catalog::{
    Decision as PublicationDecision, PublicationRequest, PublicationView,
};
use rtdb_source_state::{
    CredentialRef, Cursor, DecodeEnvironment, Frontier, FrontierFixed, HaltedReason, Lane,
    LaneCursor, MapperSpec, RefusalPolicy, SourceKindId, Tier, UpstreamId,
};
use rtdb_value::{
    error::{Anomaly, OutcomeEffect, Result},
    id::TableRef,
};
use prost::Message as _;
use sha2::{Digest, Sha256};

use crate::{
    ingest::{IngestBatch, SourceWrite},
    ledger::SubmitRefusal,
    transact::{Receipt, GuardedWrite, TxKey},
};

/// The admission kind of a request, for writer admission checks: each [`Request`] family's own kind, and
/// [`RequestKind::Erasure`] for a typed submit whose every operation is an erase (the writer's `transact_kind`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RequestKind {
    Write,
    Source,
    Erasure,
    Publication,
}

/// The closed set of requests admitted by the database writer.
/// Dispatched by one exhaustive `match` in [`crate::decide`].
pub enum Request {
    Write(Box<GuardedWrite>),
    Source(SourceStep),
    Publication(PublicationRequest),
    /// A fork family member's resolution of an erase by unit another database of its family issued: its writer's own,
    /// never a client's.
    Resolve(FamilyResolution),
    /// A place owner's internal router lifecycle transaction.
    Router(crate::typed::routers::RouterCommit),
    RouterCalibration(crate::typed::routers::RouterCalibrationCommit),
    /// A change of the anchor table (SHARD-v2 §5.1 K4, R56): an erase's freeze of its units, the clear of a stale freeze at the
    /// anchor's owner, or a purged unit's compaction. A shard writer's own, never a client's.
    Anchors(crate::anchors::AnchorCommit),
}

/// A fork family member's resolution of `erase` (`spec/erasure.allium` `EveryMemberResolvesTheFamilyErase`): an erase of
/// the versions of the member's own history that carry one of the erase's units, which owes the member's own ledger
/// entry recording the resolution. Its receipt key names the erase, so a member resolves each erase once.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FamilyResolution {
    pub erase: rtdb_fold_core::erasure::FamilyErase,
}

impl FamilyResolution {
    /// Its receipt key, `family-erase\0`, the issuer and the position, under the resolution namespace, and the digest of
    /// its canonical request.
    pub fn retry(&self) -> (TxKey, [u8; 32]) {
        let key = [b"family-erase\0".as_slice(), &self.erase.issuer, &self.erase.position.to_be_bytes()].concat();
        let mut digest = Sha256::new();
        digest.update(b"rtdb/family-erase/v1\0");
        digest.update(self.admission());
        (TxKey { namespace: Some(resolution_namespace()), key }, digest.finalize().into())
    }

    /// Its canonical `rtdb.tx.ResolutionAdmission` message.
    pub(crate) fn admission(&self) -> Vec<u8> {
        crate::family::proto::ResolutionAdmission {
            issuer: Some(self.erase.issuer.to_vec()),
            position: Some(self.erase.position),
            units: self.erase.units.iter().map(|unit| unit.to_vec()).collect(),
        }.encode_to_vec()
    }
}

/// The receipt namespace of every family erase resolution, which no client's namespace digests to.
pub(crate) fn resolution_namespace() -> [u8; 32] {
    Sha256::digest(b"rtdb/v1/family-erase-receipt\0").into()
}

impl Request {
    pub fn kind(&self) -> RequestKind {
        match self {
            Self::Write(_) => RequestKind::Write,
            Self::Source(_) => RequestKind::Source,
            Self::Publication(_) => RequestKind::Publication,
            Self::Resolve(_) => RequestKind::Erasure,
            Self::Router(router) if matches!(router.change, crate::typed::routers::RouterChange::Retire { .. }) => RequestKind::Erasure,
            Self::Router(_) | Self::RouterCalibration(_) => RequestKind::Write,
            Self::Anchors(_) => RequestKind::Erasure,
        }
    }

    pub fn tables(&self) -> BTreeSet<TableRef> {
        match self {
            Self::Write(write) => write.tables(),
            Self::Source(step) => step.tables().cloned().collect(),
            Self::Publication(_) | Self::Resolve(_) => BTreeSet::new(),
            Self::Router(_) | Self::RouterCalibration(_) => BTreeSet::from([
                crate::typed::routers::router_generations_table(), crate::typed::routers::router_models_table(),
            ]),
            Self::Anchors(_) => BTreeSet::new(),
        }
    }

    pub fn admission_bytes(&self) -> Result<u64> {
        match self {
            Self::Write(write) => write.admission_bytes(),
            Self::Source(step) => step.admission_bytes(),
            Self::Publication(_) | Self::Resolve(_) => Ok(0),
            Self::Router(request) => Ok(request.admission_bytes()),
            Self::RouterCalibration(request) => Ok(request.admission_bytes()),
            Self::Anchors(commit) => Ok(commit.admission_bytes()),
        }
    }
}

/// A source transition submitted at the database's ordering point (Pass F §1.1, §2, X7, X12).
/// Every source mutation routes exclusively through `Request::Source` and `decide_kernel`.
#[derive(Clone)]
pub enum SourceStep {
    Bind {
        retry_key: Vec<u8>,
        owner: [u8; 16],
        kind: SourceKindId,
        settings: Vec<u8>,
        credential: CredentialRef,
        decode_env: DecodeEnvironment,
        mapper: MapperSpec,
        refusal_policy: RefusalPolicy,
        cursor: Option<Cursor>,
        frontier: Option<Frontier>,
        upstream: Option<UpstreamId>,
        from_start: bool,
    },
    Unbind {
        retry_key: Vec<u8>,
    },
    /// M9 unresumable-snapshot restart: rebinds from-start with a fresh lease generation and
    /// unfixed frontier (no `snapshot_until`).
    Restart {
        bound_at: u64,
    },
    /// Durable terminal halt for `bound_at`; stale `bound_at` is refused and folds nothing (X12).
    Halt {
        bound_at: u64,
        reason: HaltedReason,
    },
    /// Marks a superseded lease release completed after `DueRunner` releases it (X7-k).
    LeaseReleased {
        generation: u64,
    },
    Ingest(IngestStep),
}

/// An ingest batch after the writer has read the erasure ledger and converted quarantine rows.
/// Its retry identity describes the upstream batch before any filtering.
#[derive(Clone)]
pub struct IngestStep {
    pub(crate) bound_at: u64,
    pub(crate) end: Cursor,
    pub(crate) frontier_fixed: Option<FrontierFixed>,
    pub(crate) rows: Vec<SourceWrite>,
    pub(crate) reinstated: Vec<Reinstated>,
    retry: SourceRetry,
}

#[derive(Clone)]
pub struct SourceRetry {
    pub(crate) key: TxKey,
    pub(crate) fingerprint: [u8; 32],
}

impl SourceRetry {
    /// An ingest's retry identity: its key, and the digest of its batch before any filtering (`rtdb.tx.IngestBatch`).
    pub fn ingest(batch: &IngestBatch) -> Result<Self> {
        Self::new(ingest_key(batch.bound_at, &batch.end), b"ingest", crate::family::source::ingest_batch(batch)?.encode_to_vec())
    }

    fn new(key: Vec<u8>, kind: &[u8], bytes: Vec<u8>) -> Result<Self> {
        let mut digest = Sha256::new();
        digest.update(b"rtdb/source-step/v1\0");
        digest.update(kind);
        digest.update([0]);
        digest.update(bytes);
        Ok(Self {
            key: TxKey {
                namespace: Some(receipt_namespace()),
                key,
            },
            fingerprint: digest.finalize().into(),
        })
    }

    pub fn key(&self) -> &TxKey {
        &self.key
    }
}

impl SourceStep {
    pub fn ingest(batch: &IngestBatch, rows: Vec<SourceWrite>, reinstated: Vec<Reinstated>) -> Result<Self> {
        Ok(Self::Ingest(IngestStep {
            bound_at: batch.bound_at,
            end: batch.end.clone(),
            frontier_fixed: batch.frontier_fixed.clone(),
            rows,
            reinstated,
            retry: SourceRetry::ingest(batch)?,
        }))
    }

    /// The step's retry identity: its key, and the digest of its `rtdb.tx.SourceStep` message (an ingest's, of the batch
    /// it was prepared from).
    pub fn retry(&self) -> Result<SourceRetry> {
        let (key, kind): (_, &[u8]) = match self {
            Self::Bind { retry_key, .. } => (bind_key(retry_key), b"bind"),
            Self::Unbind { retry_key } => (unbind_key(retry_key), b"unbind"),
            Self::Restart { bound_at } => (restart_key(*bound_at), b"restart"),
            Self::Halt { bound_at, .. } => (halt_key(*bound_at), b"halt"),
            Self::LeaseReleased { generation } => (lease_released_key(*generation), b"lease-released"),
            Self::Ingest(ingest) => {
                return Ok(SourceRetry {
                    key: ingest.retry.key.clone(),
                    fingerprint: ingest.retry.fingerprint,
                });
            }
        };
        SourceRetry::new(key, kind, crate::family::source::source_step(self)?.encode_to_vec())
    }

    pub(crate) fn rows(&self) -> &[SourceWrite] {
        match self {
            Self::Bind { .. }
            | Self::Unbind { .. }
            | Self::Restart { .. }
            | Self::Halt { .. }
            | Self::LeaseReleased { .. } => &[],
            Self::Ingest(ingest) => &ingest.rows,
        }
    }

    pub fn tables(&self) -> impl Iterator<Item = &TableRef> {
        self.rows().iter().map(|row| match row {
            SourceWrite::Put { table, .. } | SourceWrite::Delete { table, .. } => table,
        })
    }

    /// The bytes the step is admitted with: the length of its `rtdb.tx.SourceStep` message.
    pub fn admission_bytes(&self) -> Result<u64> {
        Ok(u64::try_from(crate::family::source::source_step(self)?.encoded_len()).unwrap_or(u64::MAX))
    }
}

fn restart_key(previous_binding: u64) -> Vec<u8> {
    let mut hash = Sha256::new();
    hash.update(b"rtdb/v1/source-restart\0");
    hash.update(previous_binding.to_be_bytes());
    hash.finalize().to_vec()
}

fn halt_key(bound_at: u64) -> Vec<u8> {
    let mut hash = Sha256::new();
    hash.update(b"rtdb/v1/source-halt\0");
    hash.update(bound_at.to_be_bytes());
    hash.finalize().to_vec()
}

fn lease_released_key(generation: u64) -> Vec<u8> {
    let mut hash = Sha256::new();
    hash.update(b"rtdb/v1/source-lease-released\0");
    hash.update(generation.to_be_bytes());
    hash.finalize().to_vec()
}

pub(crate) fn receipt_namespace() -> [u8; 32] {
    Sha256::digest(b"rtdb/v1/source-receipt\0").into()
}

/// An ingest's receipt key: the binding it was read under and the typed cursor it ends at, so a
/// batch that commits twice answers from its receipt, and one read again under a later binding does
/// not.
pub(crate) fn ingest_key(bound_at: u64, end: &Cursor) -> Vec<u8> {
    let mut hash = Sha256::new();
    hash.update(b"rtdb/v1/source-ingest\0");
    hash.update(bound_at.to_be_bytes());
    let upstream = end.upstream.dedupe_key();
    hash.update((upstream.len() as u64).to_be_bytes());
    hash.update(upstream.as_bytes());
    hash.update(u64::try_from(end.lanes.len()).unwrap_or(u64::MAX).to_be_bytes());
    for (lane, lane_cursor) in &end.lanes {
        match lane {
            Lane::Single => hash.update([0]),
            Lane::Partition(p) => {
                hash.update([1]);
                hash.update(p.to_be_bytes());
            }
        }
        match lane_cursor {
            LaneCursor::Unread => hash.update([0]),
            LaneCursor::Through(mark) => {
                hash.update([1]);
                hash.update(mark.at.to_be_bytes());
                match mark.tier {
                    Tier::Snapshot(seq) => {
                        hash.update([0]);
                        hash.update(seq.to_be_bytes());
                    }
                    Tier::Stream => hash.update([1]),
                }
            }
        }
    }
    hash.finalize().to_vec()
}

/// Typed refusal for a `Request::Write` submission (Pass E §3.3, Pass N §3.2, Amendment 9).
#[derive(Clone, Debug)]
pub enum WriteRefusal {
    /// Ledger domain refusal (`KeyConflict`, `KeyExpired`, `KeyWindowTooLong`); always `NotApplied`.
    Ledger(SubmitRefusal),
    /// Any other refusal or interruption, carrying its typed `Anomaly`.
    Anomaly(Anomaly),
}

/// Per-family outcome for `Request::Write` (Pass N §3.2, Amendment 9).
#[derive(Clone, Debug)]
pub enum WriteOutcome {
    Applied(Receipt),
    NotYet { retry_after: Duration },
    Refused { refusal: WriteRefusal, effect: OutcomeEffect },
}

impl WriteOutcome {
    pub fn from_ledger_refusal(refusal: SubmitRefusal) -> Self {
        Self::Refused {
            refusal: WriteRefusal::Ledger(refusal),
            effect: OutcomeEffect::NotApplied,
        }
    }

    pub fn from_anomaly(anomaly: Anomaly, handed_off: bool) -> Self {
        let effect = if handed_off { anomaly.effect() } else { OutcomeEffect::NotApplied };
        Self::Refused { refusal: WriteRefusal::Anomaly(anomaly), effect }
    }

    /// `None` when applied, else `Some(NotApplied | MayHaveApplied)`.
    pub const fn effect(&self) -> Option<OutcomeEffect> {
        match self {
            Self::Applied(_) => None,
            Self::NotYet { .. } => Some(OutcomeEffect::NotApplied),
            Self::Refused { effect, .. } => Some(*effect),
        }
    }
}

/// Per-family outcome for `Request::Source` (Pass N §3.2, Amendment 9).
#[derive(Clone, Debug)]
pub enum SourceOutcome {
    Applied(Receipt),
    NotYet { retry_after: Duration },
    Refused { anomaly: Anomaly, effect: OutcomeEffect },
}

impl SourceOutcome {
    pub fn from_anomaly(anomaly: Anomaly, handed_off: bool) -> Self {
        let effect = if handed_off { anomaly.effect() } else { OutcomeEffect::NotApplied };
        Self::Refused { anomaly, effect }
    }

    pub const fn effect(&self) -> Option<OutcomeEffect> {
        match self {
            Self::Applied(_) => None,
            Self::NotYet { .. } => Some(OutcomeEffect::NotApplied),
            Self::Refused { effect, .. } => Some(*effect),
        }
    }
}

/// Per-family outcome for `Request::Publication` (Pass N §3.2, Amendment 9).
#[derive(Clone, Debug)]
pub enum PublicationOutcome {
    Decided(PublicationDecision),
    Refused { anomaly: Anomaly, effect: OutcomeEffect },
}

impl PublicationOutcome {
    pub fn from_anomaly(anomaly: Anomaly, handed_off: bool) -> Self {
        let effect = if handed_off { anomaly.effect() } else { OutcomeEffect::NotApplied };
        Self::Refused { anomaly, effect }
    }

    pub const fn effect(&self) -> Option<OutcomeEffect> {
        match self {
            Self::Decided(_) => None,
            Self::Refused { effect, .. } => Some(*effect),
        }
    }
}

/// Closed per-family outcome sum matching [`Request`] (Pass E §3.1, Pass N §3.2, Amendment 9).
#[derive(Clone, Debug)]
pub enum RequestOutcome {
    Write(WriteOutcome),
    Source(SourceOutcome),
    Publication(PublicationOutcome),
}

impl RequestOutcome {
    pub const fn kind(&self) -> RequestKind {
        match self {
            Self::Write(_) => RequestKind::Write,
            Self::Source(_) => RequestKind::Source,
            Self::Publication(_) => RequestKind::Publication,
        }
    }

    /// `None` when applied/decided, else `Some(OutcomeEffect::{NotApplied, MayHaveApplied})`.
    pub const fn effect(&self) -> Option<OutcomeEffect> {
        match self {
            Self::Write(outcome) => outcome.effect(),
            Self::Source(outcome) => outcome.effect(),
            Self::Publication(outcome) => outcome.effect(),
        }
    }
}

fn unbind_key(retry_key: &[u8]) -> Vec<u8> {
    let mut hash = Sha256::new();
    hash.update(b"rtdb/v1/source-unbind\0");
    hash.update(retry_key);
    hash.finalize().to_vec()
}

fn bind_key(retry_key: &[u8]) -> Vec<u8> {
    let mut hash = Sha256::new();
    hash.update(b"rtdb/v1/source-bind\0");
    hash.update(retry_key);
    hash.finalize().to_vec()
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use rtdb_source_state::Mark;

    use super::*;

    #[test]
    fn ingest_retry_distinguishes_the_binding_and_end() {
        let up = UpstreamId::kafka("cluster-a", "orders").unwrap();
        let mut batch = IngestBatch {
            bound_at: 3,
            frontier_fixed: None,
            rows: Vec::new(),
            quarantine: Vec::new(),
            end: Cursor::new(
                up.clone(),
                BTreeMap::from([(Lane::Partition(0), LaneCursor::Through(Mark::kafka_offset(5).unwrap()))]),
            ),
        };
        let original = SourceRetry::ingest(&batch).unwrap();
        let same = SourceRetry::ingest(&batch).unwrap();
        assert_eq!(original.key, same.key);
        assert_eq!(original.fingerprint, same.fingerprint);
        batch.bound_at += 1;
        assert_ne!(original.key, SourceRetry::ingest(&batch).unwrap().key);
        batch.bound_at -= 1;
        batch.end = Cursor::new(
            up,
            BTreeMap::from([(Lane::Partition(0), LaneCursor::Through(Mark::kafka_offset(6).unwrap()))]),
        );
        assert_ne!(original.key, SourceRetry::ingest(&batch).unwrap().key);
    }

    #[test]
    fn per_family_outcomes_classify_not_applied_and_may_have_applied() {
        use rtdb_value::{
            error::{Code, InterruptedKind, Kind},
            timestamp::Timestamp,
        };

        let ledger = WriteOutcome::from_ledger_refusal(SubmitRefusal::KeyExpired {
            not_after: Timestamp(100),
        });
        assert_eq!(ledger.effect(), Some(OutcomeEffect::NotApplied));
        assert_eq!(RequestOutcome::Write(ledger).kind(), RequestKind::Write);

        let not_yet = WriteOutcome::NotYet { retry_after: Duration::from_millis(50) };
        assert_eq!(not_yet.effect(), Some(OutcomeEffect::NotApplied));

        let unknown = Anomaly::from_code(
            Code::new("rtdb/completion-unknown", Kind::Interrupted(InterruptedKind::CompletionUnknown)),
            "append outcome unknown",
        );
        assert_eq!(WriteOutcome::from_anomaly(unknown.clone(), false).effect(), Some(OutcomeEffect::NotApplied));
        assert_eq!(WriteOutcome::from_anomaly(unknown.clone(), true).effect(), Some(OutcomeEffect::MayHaveApplied));

        let conflict = Anomaly::from_code(rtdb_value::error::Code::new("rtdb/claim-conflict", rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::Conflict)), "stale claim");
        assert_eq!(WriteOutcome::from_anomaly(conflict, true).effect(), Some(OutcomeEffect::NotApplied));

        let source = RequestOutcome::Source(SourceOutcome::from_anomaly(unknown.clone(), true));
        assert_eq!(source.kind(), RequestKind::Source);
        assert_eq!(source.effect(), Some(OutcomeEffect::MayHaveApplied));

        let pub_ok = RequestOutcome::Publication(PublicationOutcome::Decided(PublicationDecision::Applied));
        assert_eq!(pub_ok.kind(), RequestKind::Publication);
        assert_eq!(pub_ok.effect(), None);
        assert_eq!(PublicationOutcome::from_anomaly(unknown, true).effect(), Some(OutcomeEffect::MayHaveApplied));
    }
}
