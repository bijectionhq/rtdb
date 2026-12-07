//! The closed set of kernel requests admitted at the database's ordering point.

use std::collections::BTreeSet;
use std::time::Duration;

use rtdb_fold_persisted::meta::Reinstated;
pub use rtdb_fold_persisted::catalog::{
    Decision as PublicationDecision, PublicationRequest, PublicationView,
};
pub use rtdb_reclaim::erase::decide::{
    EraseForm, ErasureDecision, ErasureRequest, PendingEraseState, PlacedEraseRow,
};
use rtdb_source_state::{
    CredentialRef, Cursor, DecodeEnvironment, Frontier, FrontierFixed, HaltedReason, Lane,
    LaneCursor, MapperSpec, RefusalPolicy, SourceKindId, Tier, UpstreamId,
};
use rtdb_value::{
    error::{Anomaly, OutcomeEffect, Result},
    id::TableRef,
};
use serde::Serialize;
use sha2::{Digest, Sha256};

use crate::{
    ingest::{IngestBatch, SourceWrite},
    ledger::SubmitRefusal,
    transact::{Receipt, Transact, TxKey, encoding},
};

/// Which kernel family a [`Request`] belongs to, for writer admission checks.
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
    Write(Box<Transact>),
    Source(SourceStep),
    Erasure(ErasureRequest),
    Publication(PublicationRequest),
}

impl Request {
    pub fn kind(&self) -> RequestKind {
        match self {
            Self::Write(_) => RequestKind::Write,
            Self::Source(_) => RequestKind::Source,
            Self::Erasure(_) => RequestKind::Erasure,
            Self::Publication(_) => RequestKind::Publication,
        }
    }

    pub fn tables(&self) -> BTreeSet<TableRef> {
        match self {
            Self::Write(write) => write.tables(),
            Self::Source(step) => step.tables().cloned().collect(),
            Self::Erasure(erasure) => BTreeSet::from([erasure.table().clone()]),
            Self::Publication(_) => BTreeSet::new(),
        }
    }

    pub fn admission_bytes(&self) -> Result<u64> {
        match self {
            Self::Write(write) => write.admission_bytes(),
            Self::Source(step) => step.admission_bytes(),
            Self::Erasure(erasure) => erasure_admission_bytes(erasure),
            Self::Publication(_) => Ok(0),
        }
    }
}

pub fn erasure_fingerprint(request: &ErasureRequest) -> Result<[u8; 32]> {
    let bytes = encoding::encode(request).map_err(|error| {
        Anomaly::incorrect("rtdb/transaction-encoding", error.to_string())
    })?;
    let mut digest = Sha256::new();
    digest.update(b"rtdb/erasure-request/v1\0");
    digest.update(bytes);
    Ok(digest.finalize().into())
}

pub fn erasure_admission_bytes(request: &ErasureRequest) -> Result<u64> {
    let length = encoding::encode(request)
        .map_err(|error| Anomaly::incorrect("rtdb/transaction-encoding", error.to_string()))?
        .len();
    Ok(u64::try_from(length).unwrap_or(u64::MAX))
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
    pub fn ingest(batch: &IngestBatch) -> Result<Self> {
        Self::new(ingest_key(batch.bound_at, &batch.end), b"ingest", batch)
    }

    fn new(key: Vec<u8>, kind: &[u8], body: &impl Serialize) -> Result<Self> {
        let bytes = encoding::encode(body).map_err(|error| {
            Anomaly::incorrect("rtdb/transaction-encoding", error.to_string())
        })?;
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

    pub fn retry(&self) -> Result<SourceRetry> {
        match self {
            Self::Bind {
                retry_key,
                owner,
                kind,
                settings,
                credential,
                decode_env,
                mapper,
                refusal_policy,
                cursor,
                frontier,
                upstream,
                from_start,
            } => SourceRetry::new(
                bind_key(retry_key),
                b"bind",
                &(
                    owner,
                    kind,
                    settings,
                    credential,
                    decode_env,
                    mapper,
                    refusal_policy,
                    cursor,
                    frontier,
                    upstream,
                    from_start,
                ),
            ),
            Self::Unbind { retry_key } => SourceRetry::new(unbind_key(retry_key), b"unbind", &()),
            Self::Restart { bound_at } => SourceRetry::new(restart_key(*bound_at), b"restart", bound_at),
            Self::Halt { bound_at, reason } => SourceRetry::new(halt_key(*bound_at), b"halt", &(bound_at, reason)),
            Self::LeaseReleased { generation } => {
                SourceRetry::new(lease_released_key(*generation), b"lease-released", generation)
            }
            Self::Ingest(ingest) => Ok(SourceRetry {
                key: ingest.retry.key.clone(),
                fingerprint: ingest.retry.fingerprint,
            }),
        }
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

    pub fn admission_bytes(&self) -> Result<u64> {
        let length = match self {
            Self::Bind {
                retry_key,
                owner,
                kind,
                settings,
                credential,
                decode_env,
                mapper,
                refusal_policy,
                cursor,
                frontier,
                upstream,
                from_start,
            } => encoding::encode(&(
                retry_key,
                owner,
                kind,
                settings,
                credential,
                decode_env,
                mapper,
                refusal_policy,
                cursor,
                frontier,
                upstream,
                from_start,
            )),
            Self::Unbind { retry_key } => encoding::encode(retry_key),
            Self::Restart { bound_at } => encoding::encode(bound_at),
            Self::Halt { bound_at, reason } => encoding::encode(&(bound_at, reason)),
            Self::LeaseReleased { generation } => encoding::encode(generation),
            Self::Ingest(ingest) => {
                encoding::encode(&(&ingest.end, &ingest.frontier_fixed, &ingest.rows, &ingest.reinstated))
            }
        }
        .map_err(|error| Anomaly::incorrect("rtdb/transaction-encoding", error.to_string()))?
        .len();
        Ok(u64::try_from(length).unwrap_or(u64::MAX))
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

/// Per-family outcome for `Request::Erasure` (Pass N §3.2, Amendment 9).
#[derive(Clone, Debug)]
pub enum ErasureOutcome {
    Applied(Receipt),
    Refused { anomaly: Anomaly, effect: OutcomeEffect },
}

impl ErasureOutcome {
    pub fn from_anomaly(anomaly: Anomaly, handed_off: bool) -> Self {
        let effect = if handed_off { anomaly.effect() } else { OutcomeEffect::NotApplied };
        Self::Refused { anomaly, effect }
    }

    pub const fn effect(&self) -> Option<OutcomeEffect> {
        match self {
            Self::Applied(_) => None,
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
    Erasure(ErasureOutcome),
    Publication(PublicationOutcome),
}

impl RequestOutcome {
    pub const fn kind(&self) -> RequestKind {
        match self {
            Self::Write(_) => RequestKind::Write,
            Self::Source(_) => RequestKind::Source,
            Self::Erasure(_) => RequestKind::Erasure,
            Self::Publication(_) => RequestKind::Publication,
        }
    }

    /// `None` when applied/decided, else `Some(OutcomeEffect::{NotApplied, MayHaveApplied})`.
    pub const fn effect(&self) -> Option<OutcomeEffect> {
        match self {
            Self::Write(outcome) => outcome.effect(),
            Self::Source(outcome) => outcome.effect(),
            Self::Erasure(outcome) => outcome.effect(),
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
            error::{AnomalyCategory, Code, InterruptedKind, Kind},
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

        let conflict = Anomaly::new(AnomalyCategory::Conflict, "rtdb/claim-conflict", "stale claim");
        assert_eq!(WriteOutcome::from_anomaly(conflict.clone(), true).effect(), Some(OutcomeEffect::NotApplied));

        let source = RequestOutcome::Source(SourceOutcome::from_anomaly(unknown.clone(), true));
        assert_eq!(source.kind(), RequestKind::Source);
        assert_eq!(source.effect(), Some(OutcomeEffect::MayHaveApplied));

        let erasure = RequestOutcome::Erasure(ErasureOutcome::from_anomaly(conflict, true));
        assert_eq!(erasure.kind(), RequestKind::Erasure);
        assert_eq!(erasure.effect(), Some(OutcomeEffect::NotApplied));

        let pub_ok = RequestOutcome::Publication(PublicationOutcome::Decided(PublicationDecision::Applied));
        assert_eq!(pub_ok.kind(), RequestKind::Publication);
        assert_eq!(pub_ok.effect(), None);
        assert_eq!(PublicationOutcome::from_anomaly(unknown, true).effect(), Some(OutcomeEffect::MayHaveApplied));
    }
}
