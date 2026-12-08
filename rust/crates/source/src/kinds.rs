//! Closed kind registry (`SourceKinds`), internal adapter traits (`SourceKind`, `UpstreamReader`),
//! and the sole probe and lease-release dispatch entry points (Pass F §1.2, §2, §3.1, M7, M21,
//! M23, X7-r, X7-r', X12'''').

use std::{collections::BTreeMap, sync::Arc};

use async_trait::async_trait;
use rtdb_effects::{Entropy, Monotonic, WallClock};
use rtdb_observe::IncidentSink;
use rtdb_outbound::OutboundConnector;
use rtdb_record_decode::{Decoder, RawRecord};
use rtdb_source_state::{
    Cursor, Evidence, EvidenceDetail, FrontierFixed, KafkaSite, OwnedBinding, PendingRelease,
    PgSite, RtdbCheck, SourceBinding, SourceKindId, UpstreamLease,
};
use rtdb_tx::ingest::CommittedThrough;
use rtdb_value::timestamp::Timestamp;

use crate::{
    MapperRegistry, SourceCredentials, SourceFault, SupervisionPolicy, TypedCredential,
    UpstreamOutage, fault::{KafkaOutage, PgOutage}, owed::probe_owes_unresumable_snapshot,
};

/// The refusal of a bind naming a kind this node's registry does not hold (Pass F §1.2 `SourceKinds`, M7): an
/// uninstalled kind is refused at bind, `rtdb/source-kind`, and nothing is applied.
pub(crate) fn kind_not_installed(kind: SourceKindId) -> rtdb_value::error::Anomaly {
    rtdb_tx::ingest::source_refusal(
        rtdb_value::error::AnomalyCategory::Unsupported,
        "rtdb/source-kind",
        format!("Source kind '{kind}' is not installed on this node"),
        rtdb_source_state::ApplyStatus::NotApplied,
    )
}

/// Result of a stateless source probe (Pass F M21, X12''', X12'''').
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProbeOutcome {
    Pending,
    Quiet,
}

/// Result of executing one upstream lease release (Pass F X7-r', X12).
/// No release outcome is ever a binding fault.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LeaseReleaseOutcome {
    Released,
    /// Upstream slot/resource already absent: counts as `Done` (X12).
    AlreadyGone,
    /// Upstream slot still held (`55006`): failed due attempt under Pass C's T34 backoff (X12).
    StillHeld(Evidence),
}

/// Event yielded by an [`UpstreamReader`] to its owning [`SourceSupervisor`](crate::SourceSupervisor).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum UpstreamEvent {
    /// Raw record with all upstream I/O and immutable schema fetches already completed.
    Record(RawRecord),
    /// Upstream keepalive carrying the latest upstream wall time for lag observation.
    Keepalive { upstream_time: Option<Timestamp> },
    /// Frontier and upstream identity learned on a from-start open (M5, D2).
    FrontierReady(FrontierFixed),
}

/// Passive upstream I/O reader owned by one [`SourceSupervisor`](crate::SourceSupervisor).
/// Holds no clock, no sleep, and no retry loop.
#[async_trait]
pub trait UpstreamReader: Send {
    fn frontier_fixed(&self) -> Option<FrontierFixed>;
    async fn next(&mut self) -> Result<UpstreamEvent, SourceFault>;
    /// Acknowledges upstream strictly through the sealed [`CommittedThrough`] token (M10).
    async fn acknowledge(&mut self, through: &CommittedThrough) -> Result<(), SourceFault>;
    async fn close(self: Box<Self>);
}

/// Passive per-kind adapter trait (internal RTDB assembly surface, NOT an application extension
/// surface; Pass F §2, M23).
/// Reached only through [`SourceKinds`].
#[async_trait]
pub trait SourceKind: Send + Sync {
    fn id(&self) -> SourceKindId;

    /// Whether a snapshot can resume across session loss (Postgres: `false`, Kafka: `true`; M9).
    fn snapshot_resumable(&self) -> bool;

    /// Admits secret-free kind settings at bind time.
    fn validate_settings(&self, settings: &[u8]) -> Result<(), SourceFault>;

    /// Builds a pure synchronous [`Decoder`] from the binding's folded `DecodeEnvironment` (M11).
    fn build_decoder(&self, binding: &OwnedBinding) -> Result<Box<dyn Decoder>, SourceFault>;

    /// Opens an [`UpstreamReader`] over the already-dereferenced typed credential and outbound connector.
    async fn open(
        &self,
        database_id: [u8; 16],
        binding: &OwnedBinding,
        cursor: Option<&Cursor>,
        credential: &TypedCredential,
        connector: &OutboundConnector,
        clock: &Arc<dyn Monotonic>,
    ) -> Result<Box<dyn UpstreamReader>, SourceFault>;

    /// Stateless, resource-free probe called ONLY through [`SourceKinds::probe`] (X12'''').
    async fn probe(
        &self,
        binding: &OwnedBinding,
        cursor: Option<&Cursor>,
        credential: &TypedCredential,
        connector: &OutboundConnector,
        clock: &Arc<dyn Monotonic>,
    ) -> std::result::Result<ProbeOutcome, UpstreamOutage>;

    /// Releases an upstream lease over the already-dereferenced typed credential, NEVER taking
    /// a `CredentialRef` or `PendingRelease` (cross-pass X7-r, X7-r').
    async fn release(
        &self,
        lease: &UpstreamLease,
        credential: &TypedCredential,
        connector: &OutboundConnector,
    ) -> std::result::Result<LeaseReleaseOutcome, UpstreamOutage>;
}

/// Immutable per-process registry of installed source kinds and all required core services
/// (Pass F §2, §3.1, M7, M21, M23, I10-22, I10-23, X7-r', X12'''').
///
/// Built once by the root with every required service as a constructor argument; has no `with_*`
/// builders so status, incidents, clock, entropy, egress, credentials, and mappers are always wired.
#[derive(Clone)]
pub struct SourceKinds {
    kinds: BTreeMap<SourceKindId, Arc<dyn SourceKind>>,
    monotonic: Arc<dyn Monotonic>,
    wall: Arc<dyn WallClock>,
    entropy: Arc<dyn Entropy>,
    incidents: Arc<dyn IncidentSink>,
    credentials: Arc<dyn SourceCredentials>,
    connector: OutboundConnector,
    mappers: Arc<MapperRegistry>,
    supervision: SupervisionPolicy,
}

impl SourceKinds {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        kinds: impl IntoIterator<Item = Arc<dyn SourceKind>>,
        monotonic: Arc<dyn Monotonic>,
        wall: Arc<dyn WallClock>,
        entropy: Arc<dyn Entropy>,
        incidents: Arc<dyn IncidentSink>,
        credentials: Arc<dyn SourceCredentials>,
        connector: OutboundConnector,
        mappers: Arc<MapperRegistry>,
        supervision: SupervisionPolicy,
    ) -> Self {
        let mut map = BTreeMap::new();
        for kind in kinds {
            map.insert(kind.id(), kind);
        }
        Self {
            kinds: map,
            monotonic,
            wall,
            entropy,
            incidents,
            credentials,
            connector,
            mappers,
            supervision,
        }
    }

    pub fn get(&self, id: SourceKindId) -> Option<&Arc<dyn SourceKind>> {
        self.kinds.get(&id)
    }

    pub fn monotonic(&self) -> &Arc<dyn Monotonic> {
        &self.monotonic
    }

    pub fn wall(&self) -> &Arc<dyn WallClock> {
        &self.wall
    }

    pub fn entropy(&self) -> &Arc<dyn Entropy> {
        &self.entropy
    }

    pub fn incidents(&self) -> &Arc<dyn IncidentSink> {
        &self.incidents
    }

    pub fn credentials(&self) -> &Arc<dyn SourceCredentials> {
        &self.credentials
    }

    pub fn connector(&self) -> &OutboundConnector {
        &self.connector
    }

    pub fn mappers(&self) -> &Arc<MapperRegistry> {
        &self.mappers
    }

    pub fn supervision(&self) -> SupervisionPolicy {
        self.supervision
    }

    /// Wraps every installed [`SourceKind`] in [`crate::faulty::FaultyKind`] under `consultation`
    /// and `process` (Pass O §3.2, N10(b)).
    pub fn decorate(
        &self,
        consultation: &rtdb_effects::deterministic::Consultation,
        process: rtdb_effects::deterministic::ProcessIdentity,
    ) -> Self {
        let kinds = self
            .kinds
            .values()
            .map(|kind| {
                Arc::new(crate::faulty::FaultyKind::new(
                    Arc::clone(kind),
                    consultation.clone(),
                    process.clone(),
                )) as Arc<dyn SourceKind>
            })
            .collect::<Vec<_>>();
        Self::new(
            kinds,
            Arc::clone(&self.monotonic),
            Arc::clone(&self.wall),
            Arc::clone(&self.entropy),
            Arc::clone(&self.incidents),
            Arc::clone(&self.credentials),
            self.connector.clone(),
            Arc::clone(&self.mappers),
            self.supervision,
        )
    }

    /// Validates a bind request at bind time: refuses an uninstalled kind (M7) and delegates
    /// secret-free settings admission to the kind.
    pub fn validate_binding(&self, kind: SourceKindId, settings: &[u8]) -> Result<(), SourceFault> {
        let Some(adapter) = self.kinds.get(&kind) else {
            let ev = match kind {
                SourceKindId::Postgres => {
                    Evidence::pg(PgSite::Session, EvidenceDetail::Check(RtdbCheck::InvalidSettings))
                }
                SourceKindId::Kafka => {
                    Evidence::kafka(KafkaSite::Metadata, EvidenceDetail::Check(RtdbCheck::InvalidSettings))
                }
            };
            return Err(SourceFault::Misconfigured(ev));
        };
        adapter.validate_settings(settings)
    }

    /// The ONE probe entry point (Pass F M21, X12'''').
    ///
    /// - If `binding` is not an owned running binding, answers `Quiet`.
    /// - If the kind is not installed on this node, answers `Pending` (fail toward waking so the
    ///   node/placement surfaces `KindNotInstalled`).
    /// - If `probe_owes_unresumable_snapshot` holds (kind `snapshot_resumable == false` and the
    ///   single pure `owes_snapshot` function returns true — frontier unfixed or cursor below it),
    ///   answers `Pending` WITHOUT calling the kind and WITHOUT any upstream call (X12'''')!
    /// - Otherwise dereferences the credential and dispatches to `kind.probe`.
    pub async fn probe(
        &self,
        binding: &SourceBinding,
        cursor: Option<&Cursor>,
    ) -> std::result::Result<ProbeOutcome, UpstreamOutage> {
        let SourceBinding::Owned(owned) = binding else {
            return Ok(ProbeOutcome::Quiet);
        };
        if owned.state != rtdb_source_state::OwnedBindingState::Running {
            return Ok(ProbeOutcome::Quiet);
        }
        let Some(kind) = self.kinds.get(&owned.kind) else {
            return Ok(ProbeOutcome::Pending);
        };
        // X12'''': unresumable owed-snapshot rule decided here before any upstream call.
        if probe_owes_unresumable_snapshot(kind.snapshot_resumable(), owned, cursor) {
            return Ok(ProbeOutcome::Pending);
        }
        let credential = match self
            .credentials
            .dereference(owned.kind, &owned.credential)
            .await
        {
            Ok(cred) => cred,
            Err(SourceFault::Transient(_)) => {
                return Err(match owned.kind {
                    SourceKindId::Postgres => UpstreamOutage::Postgres {
                        site: PgSite::Session,
                        cause: PgOutage::Transport,
                    },
                    SourceKindId::Kafka => UpstreamOutage::Kafka {
                        site: KafkaSite::Sasl,
                        cause: KafkaOutage::Transport,
                    },
                });
            }
            // Non-outage refusal answers Pending so the woken supervisor folds the binding fault (X12''').
            Err(_) => return Ok(ProbeOutcome::Pending),
        };
        kind.probe(owned, cursor, &credential, &self.connector, &self.monotonic)
            .await
    }

    /// Core source-kind dispatch of one bare [`PendingRelease`] (cross-pass X7-r, X7-r').
    /// Reads NO head and never sees Pass C's `Release`: dispatches on `pending.kind`, dereferences
    /// `pending.credential` through `SourceCredentials`, and calls `SourceKind::release` with the
    /// lease and typed credential.
    pub async fn release(
        &self,
        pending: &PendingRelease,
    ) -> std::result::Result<LeaseReleaseOutcome, UpstreamOutage> {
        let Some(kind) = self.kinds.get(&pending.kind) else {
            return Err(match pending.kind {
                SourceKindId::Postgres => UpstreamOutage::Postgres {
                    site: PgSite::SlotDrop,
                    cause: PgOutage::Transport,
                },
                SourceKindId::Kafka => UpstreamOutage::Kafka {
                    site: KafkaSite::Metadata,
                    cause: KafkaOutage::Transport,
                },
            });
        };
        let credential = self
            .credentials
            .dereference(pending.kind, &pending.credential)
            .await
            .map_err(|_| match pending.kind {
                SourceKindId::Postgres => UpstreamOutage::Postgres {
                    site: PgSite::SlotDrop,
                    cause: PgOutage::Transport,
                },
                SourceKindId::Kafka => UpstreamOutage::Kafka {
                    site: KafkaSite::Sasl,
                    cause: KafkaOutage::Transport,
                },
            })?;
        kind.release(&pending.lease, &credential, &self.connector).await
    }
}
