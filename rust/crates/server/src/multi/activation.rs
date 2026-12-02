use std::{
    num::NonZeroU64,
    path::Path,
    sync::{Arc, RwLock},
    time::Duration,
};

use bytes::Bytes;
use rtdb_db::{ServingAuthority, ServingPermit};
pub use rtdb_lineage::Binding;
use rtdb_lineage::{ACTIVATION_RECORD_VERSION, SignedApplicationCut, validate_deployment_name};
use rtdb_stream_journal::{BoxFuture, Epoch, Genesis, JournalError, JournalTrustAnchor, Lsn, StreamId, StreamJournal};
use rtdb_types::{Anomaly, AnomalyCategory, Result, rtdb_v1::Basis};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::sync::{Mutex, OnceCell};
use uuid::Uuid;

mod alias_archive;
pub(in crate::multi) use alias_archive::AliasArchivePlan;
mod funding;
pub use funding::{FundedCandidate, FundedPlacement, FundingPlan};

use crate::config::JournalFile;

mod clock;
mod control;
mod durability;
pub use durability::{HostedDurability, commission_storage_namespace, read_storage_namespace};
mod history;
mod index;
mod installation;
pub use installation::{HostedActiveBinding, HostedRecoveryPlacement, HostedReservation};
mod placement;
pub use placement::{HostedParkOrder, HostedParkState, HostedWakeOrder, HostedWakeReplacement};
pub use recovery::{HostedRecoverySource, Operation as HostedRecoveryOrder};
pub use recovery_work::HostedSourceDrainWork;
pub(super) mod destination;
pub(crate) mod operator;
#[cfg(test)]
mod timed_store_flight_tests;
pub(super) mod recovery;
pub(super) mod recovery_work;
mod shards;
mod ranked;
mod retirement;
pub use retirement::{ApplicationRetirementEvidence, HostedDisposalPlan};
mod writer_retirement;
pub use writer_retirement::WriterRetirementStream;
mod predecessor;
pub use predecessor::{HostedPredecessorHandoff, HostedPredecessorPlacement, PoolPredecessor, PredecessorDisposalPlan, PredecessorRetirement};
#[cfg(test)]
pub(super) mod testing;
pub use control::ControlJournal;
pub use operator::{HELP as ACTIVATION_HELP, Options as ActivationOptions};

use clock::{ElapsedClock, HOLDER_WINDOW};
use installation::{HostedApplication, HostedGenesis, HostedInstallation};
use predecessor::PredecessorRetirementRecord;
use shards::{ActivationProfile, ConnectedShard, Shard};

#[cfg(any(unix, feature = "backup-object-holds"))]
const BROKER_FRAME_BYTES: usize = 16 * 1024;
const RENEW_AHEAD: Duration = Duration::from_secs(1);
pub const HOSTED_WRITER_LEASE_MICROS: i64 = 3_000_000;
pub const HOSTED_WRITER_DRIFT_MICROS: i64 = 250_000;
const ATTEMPTS: usize = 8;
const UNAVAILABLE: &str = "rtdb/activation-unavailable";
/// How much longer each retry of a contested change waits, so two operators
/// that keep sealing over one another stop duelling.
const CONTENTION_BACKOFF: Duration = Duration::from_millis(4);
/// Records per page when a history is scanned backwards.
const SCAN_PAGE: u64 = 32;

pub struct ActivationAuthority {
    shards: Vec<Shard>,
    identity: Uuid,
    connection_sha256: Option<[u8; 32]>,
    serving_cell: Option<Uuid>,
    access: Access,
    clock: Arc<ElapsedClock>,
    record_grant_expiry: bool,
    recovery_grant_windows: recovery::GrantWindows,
    recovery_read_windows: recovery::GrantWindows,
}

#[derive(Clone, Copy)]
enum Access {
    Operator,
    Reader,
}

impl Access {
    fn require_operator(self) -> Result<()> {
        if matches!(self, Self::Reader) {
            return Err(Anomaly::new(
                AnomalyCategory::Forbidden,
                "rtdb/activation-operator",
                "Only the activation operator may change the binding",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ActivationStatus {
    pub binding: Binding,
    pub destination_cell: Option<Uuid>,
    pub grants_closed: bool,
    serving_cell: Option<Uuid>,
    serving_epoch: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ServingApplication {
    pub binding: Binding,
    pub stream: StreamId,
    pub minimum_head: Lsn,
    pub custody_cell: Option<Uuid>,
    pub serving_epoch: u64,
    pub handoff_fence: Option<rtdb_lineage::HandoffFence>,
    pub starting: Option<HostedWakeOrder>,
    pub funding_authority: Option<[u8; 32]>,
    pub funded_placement: Option<FundedPlacement>,
    pub portable_pages: bool,
    durability: Option<HostedDurability>,
}

impl ServingApplication {
    pub fn require_commissioned_namespaces(self, objects: Uuid, keys: [u8; 32]) -> Result<()> {
        if let Some(durability) = self.durability {
            durability.require_namespaces(objects, keys)?;
        }
        Ok(())
    }
}

#[derive(Debug, Eq, PartialEq)]
pub enum HostedPreparation {
    NeedsCommissioning(Genesis),
    Commissioned,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct Publication {
    operation: Uuid,
    predecessor: Binding,
    manifest_digest: [u8; 32],
    #[serde(default, skip_serializing_if = "Option::is_none")]
    destination_cell: Option<Uuid>,
    recovery: recovery::Completed,
    signed_segment: rtdb_lineage::SignedLineageSegment,
}

/// Produced by the destination installer after its reconstruction is committed.
#[derive(Clone, Copy)]
pub struct VerifiedSuccessor {
    predecessor: Uuid,
    successor: Uuid,
    manifest_digest: [u8; 32],
    activation_scope: Option<rtdb_db::ActivationScope>,
    destination_cell: Option<Uuid>,
    key_hold: Option<rtdb_crypt::RecoveryKeyHold>,
    hold: Option<rtdb_db::HoldRef>,
    objects_sha256: Option<[u8; 32]>,
    durability: Option<HostedDurability>,
    signed_authentication: recovery::SignedAuthentication,
    source_cut: recovery::SourceCut,
    source: recovery::InstallationSource,
}

/// The strongest custody any recovery of this database has recorded. It only
/// rises: once a recovery retained a key, later recoveries must too.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "kebab-case")]
enum Custody {
    /// No recovery was ever begun.
    #[default]
    Unused,
    /// A recovery intent, with no custody.
    Intent,
    /// The key generation and restored checkpoint are held.
    Journal,
    /// Its objects are held too.
    Hosted,
}

/// An activation control record. The head record of a control stream is the
/// database's state.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(try_from = "StateRecord", into = "StateRecord")]
struct State {
    binding: Binding,
    hosted: Option<HostedInstallation>,
    alias_archive: Option<alias_archive::AliasArchive>,
    grants_closed: bool,
    funding_authority: Option<[u8; 32]>,
    funded_placement: Option<FundedPlacement>,
    funding_plan: Option<FundingPlan>,
    funding_order: u64,
    portable_pages_since: Option<NonZeroU64>,
    placement: Option<placement::Placement>,
    prepared_wake: Option<HostedWakeOrder>,
    source_grant_drain: Option<placement::SourceGrantDrain>,
    recovery_grant_drain: Option<recovery::RecoveryGrantDrain>,
    regional_seal_epoch: Option<Epoch>,
    retirement: Option<retirement::Retirement>,
    predecessor_retirement: Option<PredecessorRetirementRecord>,
    retired_incarnations: index::Index,
    custody: Custody,
    ranked: Option<ranked::RankedState>,
    publication: Option<Publication>,
    recovery: Option<recovery::Pending>,
    prepared_move: Option<recovery::PreparedMove>,
    recovery_target: Option<HostedApplication>,
    superseded_recovery: Option<recovery::Operation>,
    history: index::Index,
    floor: Option<rtdb_lineage::SignedLineageFloor>,
}

/// The persisted form of a record, which the offline verifier parses.
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct StateRecord {
    version: u8,
    binding: Binding,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    hosted: Option<HostedInstallation>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    alias_archive: Option<alias_archive::AliasArchive>,
    grants_closed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    funding_authority: Option<[u8; 32]>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    funded_placement: Option<FundedPlacement>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    funding_plan: Option<FundingPlan>,
    #[serde(default, skip_serializing_if = "is_zero")]
    funding_order: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    portable_pages_since: Option<NonZeroU64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    placement: Option<placement::Placement>,
    #[serde(skip_serializing_if = "Option::is_none")]
    prepared_wake: Option<HostedWakeOrder>,
    #[serde(skip_serializing_if = "Option::is_none")]
    source_grant_drain: Option<placement::SourceGrantDrain>,
    #[serde(skip_serializing_if = "Option::is_none")]
    recovery_grant_drain: Option<recovery::RecoveryGrantDrain>,
    #[serde(skip_serializing_if = "Option::is_none")]
    regional_seal_epoch: Option<Epoch>,
    #[serde(skip_serializing_if = "Option::is_none")]
    retirement_epoch: Option<NonZeroU64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    retirement_cut: Option<SignedApplicationCut>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    retirement_plan: Option<HostedDisposalPlan>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    predecessor_retirement: Option<PredecessorRetirementRecord>,
    #[serde(default, skip_serializing_if = "index::Index::is_empty")]
    retired_incarnations: index::Index,
    #[serde(default, skip_serializing_if = "is_unused")]
    custody: Custody,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    ranked: Option<ranked::RankedState>,
    publication: Option<Publication>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    recovery: Option<recovery::Pending>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    prepared_move: Option<recovery::PreparedMove>,
    #[serde(skip_serializing_if = "Option::is_none")]
    recovery_target: Option<HostedApplication>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    superseded_recovery: Option<recovery::Operation>,
    #[serde(default, skip_serializing_if = "index::Index::is_empty")]
    history: index::Index,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    signed_floor: Option<rtdb_lineage::SignedLineageFloor>,
}

fn is_unused(custody: &Custody) -> bool {
    *custody == Custody::Unused
}

fn is_zero(number: &u64) -> bool { *number == 0 }

impl TryFrom<StateRecord> for State {
    type Error = &'static str;

    fn try_from(record: StateRecord) -> std::result::Result<Self, Self::Error> {
        if record.version != ACTIVATION_RECORD_VERSION {
            return Err("the activation record is of another version");
        }
        if record.funding_authority.is_some_and(|authority| authority == [0; 32]
            || record.hosted.as_ref().and_then(|hosted| hosted.reservation.as_ref()).is_none())
            || record.funding_authority.is_none() && (record.funding_order != 0 || record.funded_placement.is_some())
        {
            return Err("application funding requires a hosted installation and a funding authority");
        }
        if record.portable_pages_since.is_some_and(|revision| record.hosted.is_none() || revision.get() > record.binding.revision) {
            return Err("portable pagination requires a hosted binding at a certified revision");
        }
        let retirement = match (record.retirement_epoch, record.retirement_cut, record.retirement_plan) {
            (Some(epoch), cut, plan) => Some(retirement::Retirement { epoch, cut, plan }),
            (None, None, None) => None,
            (None, _, _) => return Err("a terminal application decision requires retirement"),
        };
        Ok(Self {
            binding: record.binding,
            hosted: record.hosted,
            alias_archive: record.alias_archive,
            grants_closed: record.grants_closed,
            funding_authority: record.funding_authority,
            funded_placement: record.funded_placement,
            funding_plan: record.funding_plan,
            funding_order: record.funding_order,
            portable_pages_since: record.portable_pages_since,
            placement: record.placement,
            prepared_wake: record.prepared_wake,
            source_grant_drain: record.source_grant_drain,
            recovery_grant_drain: record.recovery_grant_drain,
            regional_seal_epoch: record.regional_seal_epoch,
            retirement,
            predecessor_retirement: record.predecessor_retirement,
            retired_incarnations: record.retired_incarnations,
            custody: record.custody,
            ranked: record.ranked,
            publication: record.publication,
            recovery: record.recovery,
            prepared_move: record.prepared_move,
            recovery_target: record.recovery_target,
            superseded_recovery: record.superseded_recovery,
            history: record.history,
            floor: record.signed_floor,
        })
    }
}

impl From<State> for StateRecord {
    fn from(state: State) -> Self {
        Self {
            version: ACTIVATION_RECORD_VERSION,
            binding: state.binding,
            hosted: state.hosted,
            alias_archive: state.alias_archive,
            grants_closed: state.grants_closed,
            funding_authority: state.funding_authority,
            funded_placement: state.funded_placement,
            funding_plan: state.funding_plan,
            funding_order: state.funding_order,
            portable_pages_since: state.portable_pages_since,
            placement: state.placement,
            prepared_wake: state.prepared_wake,
            source_grant_drain: state.source_grant_drain,
            recovery_grant_drain: state.recovery_grant_drain,
            regional_seal_epoch: state.regional_seal_epoch,
            retirement_epoch: state.retirement.map(|retirement| retirement.epoch),
            retirement_cut: state.retirement.and_then(|retirement| retirement.cut),
            retirement_plan: state.retirement.and_then(|retirement| retirement.plan),
            predecessor_retirement: state.predecessor_retirement,
            retired_incarnations: state.retired_incarnations,
            custody: state.custody,
            ranked: state.ranked,
            publication: state.publication,
            recovery: state.recovery,
            prepared_move: state.prepared_move,
            recovery_target: state.recovery_target,
            superseded_recovery: state.superseded_recovery,
            history: state.history,
            signed_floor: state.floor,
        }
    }
}

impl State {
    fn initial(incarnation: Uuid, hosted: Option<HostedInstallation>) -> Self {
        Self {
            binding: Binding {
                incarnation,
                revision: 1,
            },
            hosted,
            alias_archive: None,
            grants_closed: false,
            funding_authority: None,
            funded_placement: None,
            funding_plan: None,
            funding_order: 0,
            portable_pages_since: None,
            placement: None,
            prepared_wake: None,
            source_grant_drain: None,
            recovery_grant_drain: None,
            regional_seal_epoch: None,
            retirement: None,
            predecessor_retirement: None,
            retired_incarnations: index::Index::default(),
            custody: Custody::Unused,
            ranked: None,
            publication: None,
            recovery: None,
            prepared_move: None,
            recovery_target: None,
            superseded_recovery: None,
            history: index::Index::default(),
            floor: None,
        }
    }

    fn custody_cell(&self) -> Option<Uuid> {
        self.publication
            .as_ref()
            .map_or_else(|| self.hosted.as_ref().map(|hosted| hosted.cell), |publication| publication.destination_cell)
    }

    fn status(&self) -> ActivationStatus {
        ActivationStatus {
            binding: self.binding,
            destination_cell: self.custody_cell(),
            grants_closed: self.grants_closed || self.placement_is_unassigned(),
            serving_cell: self.serving_cell(),
            serving_epoch: self.serving_epoch(),
        }
    }

    fn selected_application(&self, journal: &JournalTrustAnchor) -> Result<Option<ServingApplication>> {
        let (expected, stream, minimum_head) = match (&self.floor, self.signed_installation_anchor()) {
            (Some(floor), installation) => {
                let cut = floor.source;
                if installation.is_some_and(|anchor| !anchor.is_in(cut)) {
                    return Err(corrupt());
                }
                (cut.journal, cut.stream, cut.through)
            }
            (None, Some(anchor)) => (anchor.journal, anchor.stream, anchor.position),
            (None, None) => return Ok(None),
        };
        if expected != journal.journal().0 {
            return Err(conflict());
        }
        let durability = self.current_durability();
        if let Some(durability) = durability {
            durability.require_anchor(journal)?;
        }
        let minimum_head = self.placement.and_then(placement::Placement::cut)
            .map_or(minimum_head, |cut| minimum_head.max(cut.through));
        Ok(Some(ServingApplication {
            binding: self.binding, stream, minimum_head, durability,
            custody_cell: self.custody_cell(),
            serving_epoch: self.serving_epoch(),
            handoff_fence: self.regional_seal_epoch.zip(self.placement.and_then(placement::Placement::cut))
                .map(|(epoch, cut)| rtdb_lineage::HandoffFence { cut, epoch }),
            starting: None,
            funding_authority: self.funding_authority,
            funded_placement: self.funded_placement,
            portable_pages: self.portable_pages_since.is_some(),
        }))
    }

    fn require(&self, expected: Binding) -> Result<()> {
        if self.binding != expected {
            return Err(conflict());
        }
        Ok(())
    }

    fn already_published(&self, publication: &Publication, successor: Uuid) -> Result<bool> {
        if let Some(prior) = self
            .publication
            .as_ref()
            .filter(|prior| prior.operation == publication.operation)
        {
            if prior == publication && self.binding.incarnation == successor {
                return Ok(true);
            }
            return Err(conflict());
        }
        self.require(publication.predecessor)?;
        if !self.grants_closed || self.binding.incarnation == successor {
            return Err(conflict());
        }
        Ok(false)
    }
}

impl ActivationAuthority {
    #[cfg(test)]
    async fn connect(binding: &JournalFile, identity: Uuid, access: Access) -> Result<Arc<Self>> {
        let profile = ActivationProfile::new(vec![binding.clone()])?;
        let digest = profile.digest();
        Self::assemble(profile.into_shards(), identity, access, Some(digest))
    }

    fn from_profile(profile: ActivationProfile, identity: Uuid, access: Access) -> Result<Arc<Self>> {
        profile.require_identity(identity)?;
        let digest = profile.digest();
        Self::assemble(profile.into_shards(), identity, access, Some(digest))
    }

    /// Validate an installed activation profile and return its authority ID and connection digest.
    pub fn profile_identity(path: &Path) -> Result<(Uuid, [u8; 32])> {
        let profile = ActivationProfile::read(path)?;
        Ok((profile.authority_id(), profile.digest()))
    }

    pub(super) fn connect_profile_reader(path: &Path, identity: Uuid) -> Result<Arc<Self>> {
        Self::from_profile(ActivationProfile::read(path)?, identity, Access::Reader)
    }

    /// Opens a regional serving reader without an application cell or writer credentials.
    pub fn regional_reader(path: &Path, identity: Uuid) -> Result<Arc<Self>> {
        Self::connect_profile_reader(path, identity)
    }

    pub fn pool_custody_operator(path: &Path, identity: Uuid, digest: [u8; 32]) -> Result<Arc<Self>> {
        let profile = ActivationProfile::read(path)?;
        if profile.digest() != digest { return Err(configuration()); }
        Self::from_profile(profile, identity, Access::Operator)
    }

    /// Opens commissioning authority for the exact cell and installed profile.
    pub fn hosted_cell_operator(path: &Path, identity: Uuid, digest: [u8; 32], cell: Uuid) -> Result<Arc<Self>> {
        if cell.is_nil() { return Err(configuration()); }
        let mut authority = Self::pool_custody_operator(path, identity, digest)?;
        Arc::get_mut(&mut authority).ok_or_else(configuration)?.serving_cell = Some(cell);
        Ok(authority)
    }

    /// Reads the authority profile selected by `RTDB_ACTIVATION_JOURNAL`.
    pub async fn for_development(
        data_journal: &JournalFile,
    ) -> Result<Option<Arc<Self>>> {
        configured_authority(Some(data_journal), Access::Reader).await
    }

    /// An operator of the control streams in one commissioned namespace.
    pub async fn with_journal(
        journal: Arc<dyn ControlJournal>,
        namespace: StreamId,
        namespace_genesis: Genesis,
        identity: Uuid,
    ) -> Result<Arc<Self>> {
        Self::with_access(journal, namespace, namespace_genesis, identity, Access::Operator).await
    }

    async fn with_access(
        journal: Arc<dyn ControlJournal>,
        namespace: StreamId,
        namespace_genesis: Genesis,
        identity: Uuid,
        access: Access,
    ) -> Result<Arc<Self>> {
        if namespace_genesis.stream_id() != namespace || !StreamJournal::is_opening_namespace(&namespace_genesis) {
            return Err(configuration());
        }
        if matches!(access, Access::Operator) {
            journal.create(namespace_genesis).await.map_err(journal_error)?;
        }
        Self::assemble(vec![Shard::Connected(ConnectedShard::new(journal, namespace))], identity, access, None)
    }

    fn assemble(
        shards: Vec<Shard>,
        identity: Uuid,
        access: Access,
        connection_sha256: Option<[u8; 32]>,
    ) -> Result<Arc<Self>> {
        if identity.is_nil() || shards.is_empty() {
            return Err(conflict());
        }
        let clock: Arc<ElapsedClock> = Arc::new(clock::continuous_now);
        clock().ok_or_else(clock::unavailable)?;
        let record_grant_expiry = match std::env::var("RTDB_ACTIVATION_WRITE_GRANT_EXPIRY").as_deref() {
            Ok("1") => true,
            Ok("0") | Err(std::env::VarError::NotPresent) => false,
            _ => return Err(Anomaly::incorrect(
                "rtdb/activation-configuration", "RTDB_ACTIVATION_WRITE_GRANT_EXPIRY requires 0 or 1",
            )),
        };
        Ok(Arc::new(Self {
            shards,
            identity,
            connection_sha256,
            serving_cell: None,
            access,
            clock,
            record_grant_expiry,
            recovery_grant_windows: recovery::GrantWindows::default(),
            recovery_read_windows: recovery::GrantWindows::default(),
        }))
    }

    /// A single-file local authority, for development and tests.
    pub async fn open_local(path: &Path, identity: Uuid) -> Result<Arc<Self>> {
        let journal = Arc::new(control::LocalJournal::open(path).map_err(super::io_error)?);
        let namespace = control::local_root().stream_id();
        Self::assemble(vec![Shard::Connected(ConnectedShard::new(journal, namespace))], identity, Access::Operator, None)
    }

    pub fn identity(&self) -> Uuid {
        self.identity
    }

    pub(super) fn connection_digest(&self) -> Result<[u8; 32]> {
        self.connection_sha256.ok_or_else(configuration)
    }

    #[cfg(test)]
    pub(super) async fn connect_reader(binding: &JournalFile, identity: Uuid) -> Result<Arc<Self>> {
        Self::connect(binding, identity, Access::Reader).await
    }

    /// Opens the independent activation authority installed for a hosted cell.
    #[cfg(feature = "s3")]
    pub async fn for_bound_cell(database: &JournalFile) -> Result<Arc<Self>> {
        installed(Some(database)).await?.ok_or_else(configuration)
    }

    /// Opens activation control with commissioning credentials for a hosted cell.
    #[cfg(any(feature = "s3", feature = "backup-object-holds"))]
    pub async fn for_bound_cell_operator(database: &JournalFile) -> Result<Arc<Self>> {
        configured_authority(Some(database), Access::Operator).await?.ok_or_else(configuration)
    }

    pub fn scope(&self, name: &str) -> Result<rtdb_db::ActivationScope> {
        rtdb_db::ActivationScope::for_cell(self.identity, name, self.serving_cell)
    }

    fn shard_number(&self, name: &str) -> Result<usize> {
        validate_deployment_name(name)?;
        Ok(shards::select(self.identity, name, self.shards.len()))
    }

    async fn shard(&self, name: &str) -> Result<&ConnectedShard> {
        self.shards[self.shard_number(name)?].connect().await
    }

    fn independent_of(&self, anchor: &JournalTrustAnchor) -> bool {
        self.shards.iter().all(|shard| shard.anchor().is_some_and(|control| control.independent_of(anchor)))
    }

    pub(crate) fn control_stream(&self, name: &str) -> Result<StreamId> {
        Ok(self.shards[self.shard_number(name)?].key(control_key(self.identity, name)?)?.stream_id())
    }

    pub fn successor_incarnation(
        &self,
        name: &str,
        expected: Binding,
        operation: Uuid,
    ) -> Result<Uuid> {
        self.successor_incarnation_in_cell(name, expected, operation, None)
    }

    pub(super) fn successor_incarnation_in_cell(
        &self,
        name: &str,
        expected: Binding,
        operation: Uuid,
        cell: Option<Uuid>,
    ) -> Result<Uuid> {
        successor_incarnation(self.identity, name, expected, operation, cell)
    }

    /// Opens the deployment's stable control stream and commits its first record.
    pub async fn bootstrap(&self, name: &str, incarnation: Uuid) -> Result<Binding> {
        if incarnation.is_nil() {
            return Err(conflict());
        }
        self.ensure_control_stream(name).await?;
        let initial = State::initial(incarnation, None);
        let state = self.change(name, |state| match state {
            None => Ok(Some(initial.clone())),
            Some(state) if state.binding == initial.binding && state.hosted.is_none() => Ok(None),
            Some(_) => Err(conflict()),
        }).await?;
        Ok(state.binding)
    }

    async fn ensure_control_stream(&self, name: &str) -> Result<()> {
        self.access.require_operator()?;
        let shard = &self.shards[self.shard_number(name)?];
        let key = shard.key(control_key(self.identity, name)?)?;
        let journal = &shard.connect().await?.journal;
        for attempt in 0..ATTEMPTS {
            wait_for_contention(attempt).await;
            match journal.open_keyed(key).await {
                Ok(stream) if stream == key.stream_id() => return Ok(()),
                Ok(_) => return Err(corrupt()),
                Err(JournalError::Unavailable | JournalError::Fenced { .. } | JournalError::Conflict { .. }) => (),
                Err(error) => return Err(journal_error(error)),
            }
        }
        Err(unavailable())
    }

    pub async fn binding(&self, name: &str) -> Result<Binding> {
        Ok(self.status(name).await?.binding)
    }

    pub async fn status(&self, name: &str) -> Result<ActivationStatus> {
        let (_, state) = self.read(name).await?;
        Ok(state.ok_or_else(unavailable)?.status())
    }

    pub async fn serving_application(
        &self, name: &str, application: &JournalTrustAnchor,
    ) -> Result<Option<ServingApplication>> {
        let (head, record) = self.read_record(name).await?;
        let (state, bytes) = record.ok_or_else(unavailable)?;
        let starting = state.starting_wake().filter(|wake| Some(wake.cell) == self.serving_cell);
        if starting.is_none() && (state.status().grants_closed || state.serving_cell() != self.serving_cell
            || state.prepared_move.as_ref().is_some_and(recovery::PreparedMove::admission_paused))
        {
            return Ok(None);
        }

        if !self.control_anchor(name).ok_or_else(unavailable)?.independent_of(application) {
            return Err(conflict());
        }
        let selected = state.selected_application(application)?.map(|mut selected| {
            if let Some(wake) = starting {
                selected.starting = Some(wake);
                selected.serving_epoch = wake.park.serving_epoch + 1;
            }
            selected
        });
        if selected.is_some_and(|application| {
            application.handoff_fence.is_some() || application.funding_authority.is_some() || application.portable_pages
        }) {
            self.control_proof(name, self.control_stream(name)?, head, &bytes).await?;
        }
        Ok(selected)
    }

    fn require_cell_binding(&self, state: &State, expected: Binding) -> Result<()> {
        state.require(expected)?;
        if state.custody_cell() != Some(self.serving_cell.ok_or_else(configuration)?) {
            return Err(conflict());
        }
        Ok(())
    }

    /// Closes the grants of an incarnation that no recovery is using, so
    /// nothing renews and the serving holder fails closed.
    pub async fn close_grants(&self, name: &str, expected: Binding) -> Result<()> {
        self.change(name, |state| {
            let state = state.ok_or_else(unavailable)?;
            state.require(expected)?;
            if state.custody >= Custody::Intent || state.ranked.is_some() || state.placement_is_unassigned()
                || state.hosted.as_ref().is_some_and(|hosted| hosted.reservation.is_some())
            {
                return Err(conflict());
            }
            if state.grants_closed {
                return Ok(None);
            }
            let mut next = state.clone();
            next.grants_closed = true;
            Ok(Some(next))
        })
        .await
        .map(drop)
    }

    fn install_binding(
        &self,
        state: &State,
        publication: &Publication,
        incarnation: Uuid,
    ) -> Result<State> {
        let mut next = state.clone();
        let predecessor = publication.predecessor;
        next.binding = Binding {
            incarnation,
            revision: predecessor.revision.checked_add(1).ok_or_else(conflict)?,
        };
        next.grants_closed = false;
        next.alias_archive = None;
        next.funding_authority = None;
        next.funded_placement = None;
        next.funding_plan = None;
        next.funding_order = 0;
        next.placement = None;
        next.source_grant_drain = None;
        next.recovery_grant_drain = None;
        next.regional_seal_epoch = None;
        next.publication = Some(publication.clone());
        next.recovery = None;
        next.prepared_move = None;
        next.recovery_target = None;
        next.superseded_recovery = None;
        next.floor = None;
        if let Some(ranked) = &mut next.ranked {
            ranked.provider = None;
            ranked.closure = None;
        }
        Ok(next)
    }

    pub fn serving_authority(
        self: &Arc<Self>,
        name: &str,
        binding: Binding,
    ) -> Result<Arc<dyn ServingAuthority>> {
        self.serving_authority_for_cell(name, binding, self.serving_cell)
    }

    pub fn serving_authority_at(
        self: &Arc<Self>, name: &str, binding: Binding, serving_epoch: u64,
    ) -> Result<Arc<dyn ServingAuthority>> {
        self.bound_serving_authority(name, binding, self.serving_cell, serving_epoch, GrantMode::Serving)
    }

    pub fn writer_startup_authority(
        self: &Arc<Self>, name: &str, binding: Binding, serving_epoch: u64, wake: Uuid,
    ) -> Result<Arc<dyn ServingAuthority>> {
        self.bound_serving_authority(name, binding, self.serving_cell, serving_epoch, GrantMode::WriterStartup(wake))
    }

    pub fn wake_serving_authority(
        self: &Arc<Self>, name: &str, binding: Binding, serving_epoch: u64, wake: Uuid,
    ) -> Result<Arc<dyn ServingAuthority>> {
        self.bound_serving_authority(name, binding, self.serving_cell, serving_epoch, GrantMode::Wake(wake))
    }

    pub(super) fn unplaced_serving_authority(
        self: &Arc<Self>, name: &str, binding: Binding,
    ) -> Result<Arc<dyn ServingAuthority>> {
        self.bound_serving_authority(name, binding, self.serving_cell, 0, GrantMode::Unplaced)
    }

    pub(super) fn serving_authority_for_cell(
        self: &Arc<Self>,
        name: &str,
        binding: Binding,
        cell: Option<Uuid>,
    ) -> Result<Arc<dyn ServingAuthority>> {
        self.bound_serving_authority(name, binding, cell, 0, GrantMode::Serving)
    }

    fn bound_serving_authority(
        self: &Arc<Self>, name: &str, binding: Binding, cell: Option<Uuid>, serving_epoch: u64, mode: GrantMode,
    ) -> Result<Arc<dyn ServingAuthority>> {
        validate_deployment_name(name)?;
        Ok(Arc::new(ServingBinding(Arc::new(BoundAuthority {
            authority: Arc::clone(self),
            name: name.to_owned(),
            binding,
            cell,
            serving_epoch,
            mode,
            grant: RwLock::new(None),
            renewal: Arc::new(Mutex::new(None)),
            lineage: OnceCell::new(),
        }))))
    }

    /// The head and the state it holds. A database with no control stream, or
    /// one with no record yet, has no state.
    async fn read(&self, name: &str) -> Result<(Lsn, Option<State>)> {
        let (head, record) = self.read_record(name).await?;
        Ok((head, record.map(|(state, _)| state)))
    }

    /// The head record of the control stream: `h = head()`, then the record at
    /// `h` read through `h`, which is the committed record whatever page serves it.
    async fn read_record(&self, name: &str) -> Result<(Lsn, Option<(State, Bytes)>)> {
        let stream = self.control_stream(name)?;
        let head = match self.shard(name).await?.journal.head(stream).await {
            Ok(head) => head,
            // Its binder crashed before creating it: no record yet.
            Err(JournalError::NotFound) => Lsn(0),
            Err(error) => return Err(journal_error(error)),
        };
        if head == Lsn(0) {
            return Ok((head, None));
        }
        Ok((head, Some(self.checked_head_record(name, stream, head).await?)))
    }

    async fn checked_head_record(&self, name: &str, stream: StreamId, head: Lsn) -> Result<(State, Bytes)> {
        let (state, bytes) = self.record_at(name, stream, head, head).await?;
        if self.retired_incarnation(name, stream, head, &state, state.binding.incarnation).await? {
            return Err(corrupt());
        }
        Ok((state, bytes))
    }

    /// The record committed at `at`, read through `through`.
    async fn record_at(
        &self,
        name: &str,
        stream: StreamId,
        at: Lsn,
        through: Lsn,
    ) -> Result<(State, Bytes)> {
        let page = control::read_through(self.shard(name).await?.journal.as_ref(), stream, at, 1, through, ATTEMPTS)
            .await
            .map_err(journal_error)?;
        let [(found, bytes)] = page.records.as_slice() else {
            return Err(unavailable());
        };
        if *found != at {
            return Err(corrupt());
        }
        let state: State = serde_json::from_slice(bytes).map_err(|_| corrupt())?;
        self.validate(name, &state)?;
        Ok((state, bytes.clone()))
    }

    fn validate(&self, name: &str, state: &State) -> Result<()> {
        if state.publication.as_ref().map(|publication| &publication.signed_segment)
            .is_some_and(|segment| !segment.valid() || segment.authority != self.identity || segment.database != name)
            || state
                .floor
                .as_ref()
                .is_some_and(|floor| !history::valid_floor(floor, self.identity, name, state.binding))
            || state.custody_cell().is_some_and(|cell| cell.is_nil())
            || state.binding.incarnation.is_nil()
            || state.binding.revision == 0
            || state.retirement.is_some_and(|retirement| !retirement.valid(state))
            || !state.valid_predecessor_retirement()
            || !state.valid_ranked()
            || !state.valid_hosted_installation()
            || state.alias_archive.is_some_and(|alias| !alias.valid_for(state))
            || !state.valid_placement()
            || !state.valid_recovery()
            || !state.valid_prepared_move()
            || state.funded_placement.is_some_and(|allocation| !allocation.valid_for(state))
            || state.funding_plan.is_some_and(|plan| state.funded_placement.is_some() || !plan.valid_for(state))
        {
            return Err(corrupt());
        }
        Ok(())
    }

    /// One change of the control stream (section 4.6): evaluate `next` on the
    /// record at the head, seal, check that the head did not move, and append
    /// at `head + 1`. Racing operators serialize: only one append commits at a
    /// position, and the loser re-reads. A crash between seal and append leaves
    /// a seal, and the next change seals higher.
    async fn change(
        &self,
        name: &str,
        mut next: impl FnMut(Option<&State>) -> Result<Option<State>>,
    ) -> Result<State> {
        self.change_with_preparation(name, TransitionRead::None, |state, _| next(state), |_| Ok(None)).await
    }

    async fn change_with_preparation(
        &self,
        name: &str,
        read: TransitionRead,
        mut next: impl FnMut(Option<&State>, Option<PredecessorRetirement>) -> Result<Option<State>>,
        mut prepare: impl FnMut(&State) -> Result<Option<(recovery::Intent, recovery_work::RecoveryPreparation)>>,
    ) -> Result<State> {
        self.access.require_operator()?;
        let shard = self.shard(name).await?;
        let stream = self.control_stream(name)?;
        for attempt in 0..ATTEMPTS {
            wait_for_contention(attempt).await;
            let (head, observed) = match self.read_record(name).await {
                Err(error) if error.code == UNAVAILABLE => continue,
                result => result?,
            };
            let prior = observed.as_ref().map(|(state, _)| state);
            let retirement = match (read, prior) {
                (TransitionRead::Begin(intent), Some(state)) if state.binding == intent.operation.predecessor => {
                    if !self.can_begin_recovery(name, state, head, intent).await? { return Err(conflict()); }
                    None
                }
                (TransitionRead::Predecessor { cell, publication }, Some(_)) => {
                    let retirement = self.indexed_predecessor_retirement(name, cell, head).await?.map(|(_, retirement, _)| retirement);
                    if retirement.is_none() && let Some(publication) = publication
                        && self.last_cell_activation(name, cell, head).await?.ok_or_else(corrupt)? > publication
                    {
                        return Err(conflict());
                    }
                    retirement
                }
                _ => None,
            };
            let Some(mut state) = next(prior, retirement)? else {
                return observed.map(|(state, _)| state).ok_or_else(corrupt);
            };
            if let Some((intent, preparation)) = prepare(&state)? {
                self.reserve_hosted_recovery(name, &state, intent, preparation).await?;
            }
            history::index_retired_incarnation(shard, stream, head, prior, &mut state).await?;
            history::index_change(shard, stream, head, prior, &mut state).await?;
            if state.alias_archive.is_some_and(|alias| !alias.valid_for(&state)) { return Err(conflict()); }
            let bytes = serde_json::to_vec(&state)
                .map(Bytes::from)
                .map_err(|_| corrupt())?;
            match shard.append_control_records(stream, head, vec![bytes], None).await {
                Ok(true) => return Ok(state),
                Ok(false) => (),
                Err(error) if error.code == UNAVAILABLE => (),
                Err(error) => return Err(error),
            }
        }
        Err(unavailable())
    }

}

async fn wait_for_contention(attempt: usize) {
    if attempt > 0 {
        let jitter = (Uuid::new_v4().as_u128() % 4) as u32;
        tokio::time::sleep(CONTENTION_BACKOFF * (attempt as u32 + jitter)).await;
    }
}

#[derive(Clone, Copy)]
enum TransitionRead {
    None,
    Begin(recovery::Intent),
    Predecessor { cell: Uuid, publication: Option<Lsn> },
}

impl ConnectedShard {
    async fn append_control_records(
        &self, stream: StreamId, head: Lsn, records: Vec<Bytes>, discard_through: Option<Lsn>,
    ) -> Result<bool> {
        let epoch = Epoch(self.epoch_hint(stream).0.checked_add(1).ok_or_else(unavailable)?);
        match self.journal.seal(stream, epoch).await {
            Ok(sealed) => {
                self.remember_epoch(stream, epoch);
                if sealed != head {
                    return Ok(false);
                }
            }
            Err(JournalError::Fenced { current }) => {
                self.remember_epoch(stream, current);
                return Ok(false);
            }
            Err(error) => return Err(journal_error(error)),
        }
        if let Some(through) = discard_through {
            match self.journal.trim(stream, epoch, through).await {
                Ok(()) => (),
                Err(JournalError::Fenced { current }) => {
                    self.remember_epoch(stream, current);
                    return Ok(false);
                }
                Err(error) => return Err(journal_error(error)),
            }
        }
        let at = Lsn(head.0.checked_add(1).ok_or_else(unavailable)?);
        let end = Lsn(head.0.checked_add(records.len() as u64).ok_or_else(unavailable)?);
        match self.journal.append(stream, epoch, at, records).await {
            Ok(committed) if committed == end => Ok(true),
            Ok(_) => Err(corrupt()),
            Err(JournalError::Fenced { current }) => {
                self.remember_epoch(stream, current);
                Ok(false)
            }
            Err(JournalError::Conflict { .. }) => Ok(false),
            Err(error) => Err(journal_error(error)),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum GrantMode { Serving, Unplaced, WriterStartup(Uuid), Wake(Uuid) }

struct BoundAuthority {
    authority: Arc<ActivationAuthority>,
    name: String,
    binding: Binding,
    cell: Option<Uuid>,
    serving_epoch: u64,
    mode: GrantMode,
    grant: RwLock<Option<ServingPermit>>,
    renewal: Arc<Mutex<Option<VerifiedGrantState>>>,
    lineage: OnceCell<history::CertifiedLineage>,
}

#[derive(Clone, Copy)]
struct VerifiedGrantState {
    stream: StreamId,
    head: Lsn,
    status: ActivationStatus,
    hosted_reservation: bool,
    admission_paused: bool,
    starting: Option<HostedWakeOrder>,
    serving_operation: Option<Uuid>,
}

impl BoundAuthority {
    fn cached(&self) -> Option<(ServingPermit, Duration)> {
        let cached = self.grant.read().unwrap();
        let permit = cached.as_ref()?;
        Some((permit.clone(), permit.remaining().ok()?))
    }

    async fn grant_state(
        &self,
        verified: &mut Option<VerifiedGrantState>,
    ) -> Result<VerifiedGrantState> {
        let authority = &self.authority;
        let stream = authority.control_stream(&self.name)?;
        let journal = &authority.shard(&self.name).await?.journal;
        let head = journal
            .head(stream)
            .await
            .map_err(journal_error)?;
        if head == Lsn(0) {
            return Err(unavailable());
        }

        if let Some(prior) = verified.as_ref().filter(|prior| prior.stream == stream) {
            if head < prior.head {
                return Err(unavailable());
            }
            if head == prior.head {
                // Trimming can remove the head record without advancing the head.
                let page = journal
                    .read(stream, head, 0, Duration::ZERO)
                    .await
                    .map_err(journal_error)?;
                if page.floor > head {
                    return Err(corrupt());
                }
                if page.head >= head {
                    return Ok(*prior);
                }
            }
        }

        let (state, _) = authority.checked_head_record(&self.name, stream, head).await?;
        let current = VerifiedGrantState {
            stream,
            head,
            status: state.status(),
            hosted_reservation: state.hosted.as_ref().is_some_and(|hosted| hosted.reservation.is_some()),
            admission_paused: state.prepared_move.as_ref().is_some_and(recovery::PreparedMove::admission_paused),
            starting: state.starting_wake(),
            serving_operation: state.serving_operation(),
        };
        *verified = Some(current);
        Ok(current)
    }

    async fn renew(&self, verified: &mut Option<VerifiedGrantState>) -> Result<ServingPermit> {
        let clock = &self.authority.clock;
        let requested_at = clock().ok_or_else(clock::unavailable)?;
        let VerifiedGrantState { status, hosted_reservation, admission_paused, starting, serving_operation, .. } = self.grant_state(verified).await?;
        let serving = !status.grants_closed && status.serving_cell == self.cell && status.serving_epoch == self.serving_epoch &&
            match self.mode {
                GrantMode::WriterStartup(wake) | GrantMode::Wake(wake) => serving_operation == Some(wake),
                GrantMode::Serving | GrantMode::Unplaced => true,
            };
        let preparing = starting.is_some_and(|wake| {
            self.mode == GrantMode::WriterStartup(wake.operation_id) && Some(wake.cell) == self.cell
                && wake.park.serving_epoch.checked_add(1) == Some(self.serving_epoch)
        });
        if admission_paused || status.binding != self.binding || (!serving && !preparing) || self.mode == GrantMode::Unplaced && hosted_reservation {
            return Err(not_active());
        }
        let permit = ServingPermit::bounded(requested_at, HOLDER_WINDOW, clock.clone())?;
        *self.grant.write().unwrap() = Some(permit.clone());
        Ok(permit)
    }
}

struct ServingBinding(Arc<BoundAuthority>);

impl ServingAuthority for ServingBinding {
    fn prepare_lineage(&self) -> BoxFuture<'_, Result<()>> {
        Box::pin(async {
            self.0.lineage.get_or_try_init(|| self.0.authority.certified_lineage(&self.0.name, self.0.binding)).await.map(drop)
        })
    }

    fn translate_read_floor(&self, basis: Basis) -> BoxFuture<'_, Result<Basis>> {
        Box::pin(async move {
            match self.0.lineage.get() {
                Some(lineage) => lineage.translate(basis, history::PredecessorBasis::Floor),
                None => self.0.authority.translate_read_floor(&self.0.name, self.0.binding, basis).await,
            }
        })
    }

    fn translate_exact_basis(&self, basis: Basis) -> BoxFuture<'_, Result<Basis>> {
        Box::pin(async move {
            match self.0.lineage.get() {
                Some(lineage) => lineage.translate(basis, history::PredecessorBasis::Exact),
                None => self.0.authority.translate_exact_basis(&self.0.name, self.0.binding, basis).await,
            }
        })
    }

    fn acquire(&self) -> BoxFuture<'_, Result<ServingPermit>> {
        Box::pin(async move {
            let binding = &self.0;
            if let Some((permit, remaining)) = binding.cached() {
                if remaining <= RENEW_AHEAD
                    && let Ok(mut renewing) = binding.renewal.clone().try_lock_owned()
                {
                    let binding = binding.clone();
                    tokio::spawn(async move {
                        let _ = binding.renew(&mut renewing).await;
                    });
                }
                return Ok(permit);
            }
            let mut renewing = binding.renewal.lock().await;
            if let Some((permit, _)) = binding.cached() {
                return Ok(permit);
            }
            binding.renew(&mut renewing).await
        })
    }
}

fn unavailable() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Unavailable,
        UNAVAILABLE,
        "The database serving authority is unavailable",
    )
}

fn not_active() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Unavailable,
        "rtdb/activation-fenced",
        "The database incarnation may not serve",
    )
}

/// The incarnation a successor operation publishes: derived from the
/// authority, the database, the next revision and the operation, so every
/// operator names the same candidate. Control streams are bound, not derived,
/// so the stream is not part of it.
fn successor_incarnation(
    authority: Uuid,
    name: &str,
    expected: Binding,
    operation: Uuid,
    cell: Option<Uuid>,
) -> Result<Uuid> {
    if operation.is_nil() || cell.is_some_and(|id| id.is_nil()) {
        return Err(conflict());
    }
    validate_deployment_name(name)?;
    let next_revision = expected.revision.checked_add(1).ok_or_else(conflict)?;
    let mut digest = Sha256::new();
    if let Some(cell) = cell {
        digest.update(b"rtdb.activation.cell-successor.v2");
        digest.update(cell.as_bytes());
    } else {
        digest.update(b"rtdb.activation.successor.v2");
    }
    digest.update(authority.as_bytes());
    digest.update((name.len() as u64).to_be_bytes());
    digest.update(name.as_bytes());
    digest.update(next_revision.to_be_bytes());
    digest.update(operation.as_bytes());
    Ok(Uuid::from_bytes(
        digest.finalize()[..16].try_into().unwrap(),
    ))
}

fn conflict() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Conflict,
        "rtdb/activation-conflict",
        "The database activation does not match the current incarnation",
    )
}

fn control_key(authority: Uuid, name: &str) -> Result<[u8; 32]> {
    validate_deployment_name(name)?;
    let mut hash = Sha256::new();
    hash.update(b"rtdb.activation.control/v1\0");
    hash.update(authority.as_bytes());
    hash.update(name.as_bytes());
    Ok(hash.finalize().into())
}

fn corrupt() -> Anomaly {
    Anomaly::fault(
        "rtdb/activation-state",
        "The activation journal contains an invalid binding",
    )
}

/// A failed call on a control stream. Nothing deletes or trims one, so a
/// deleted or corrupted stream is a fault, and everything else is retried.
fn journal_error(error: JournalError) -> Anomaly {
    match error {
        JournalError::Deleted | JournalError::Corrupted | JournalError::Trimmed { .. } => corrupt(),
        _ => unavailable(),
    }
}

/// A reader of the installed control journal. A supplied application binding
/// must name an independent journal.
#[cfg(any(feature = "s3", feature = "backup-object-holds"))]
pub(super) async fn installed(
    database: Option<&JournalFile>,
) -> Result<Option<Arc<ActivationAuthority>>> {
    configured_authority(database, Access::Reader).await
}

async fn configured_authority(
    database: Option<&JournalFile>, access: Access,
) -> Result<Option<Arc<ActivationAuthority>>> {
    let Some((profile, identity, cell)) = environment()? else {
        return Ok(None);
    };
    if database.is_some_and(|database| !profile.independent_of(&database.anchor)) {
        return Err(configuration());
    }
    let mut authority = ActivationAuthority::from_profile(profile, identity, access)?;
    Arc::get_mut(&mut authority)
        .expect("just connected")
        .serving_cell = cell;
    Ok(Some(authority))
}

fn environment() -> Result<Option<(ActivationProfile, Uuid, Option<Uuid>)>> {
    let file = match std::env::var("RTDB_ACTIVATION_JOURNAL") {
        Ok(value) => value,
        Err(std::env::VarError::NotPresent) => return Ok(None),
        Err(_) => return Err(configuration()),
    };
    let env = |name| std::env::var(name).map_err(|_| configuration());
    let identity =
        Uuid::parse_str(&env("RTDB_ACTIVATION_AUTHORITY_ID")?).map_err(|_| configuration())?;
    let profile = ActivationProfile::read(Path::new(&file))?;
    let cell = match std::env::var("RTDB_ACTIVATION_CELL_ID") {
        Ok(value) => Some(
            Uuid::parse_str(&value)
                .ok()
                .filter(|cell| !cell.is_nil())
                .ok_or_else(configuration)?,
        ),
        Err(std::env::VarError::NotPresent) => None,
        Err(_) => return Err(configuration()),
    };
    Ok(Some((profile, identity, cell)))
}

fn configuration() -> Anomaly {
    Anomaly::incorrect(
        "rtdb/activation-configuration",
        "Activation requires an independent shard profile and an authority ID",
    )
}

#[cfg(test)]
mod tests;
