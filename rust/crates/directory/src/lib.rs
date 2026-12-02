//! Compute placement, holder leases and installation lifecycle for hosted RTDB Multi.
//!
//! The directory orders placement changes with versioned replaces. Activation
//! selects the application stream and Logkeeper owns its writer epoch.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;
use std::path::Path;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use parking_lot::Mutex;
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use serde::{Deserialize, Serialize};

mod state_file;
mod application_work;
use application_work::{ApplicationWork, ApplicationWorkIndex};
pub use application_work::{ApplicationCheckpointProbe, CompletedApplicationCheckpoint};
pub mod feed;
pub mod policy;
mod watch;
#[cfg(feature = "network")]
pub mod network;
#[cfg(feature = "dynamodb")]
pub mod dynamo;

pub use feed::ChangeFeed;
mod writer;
pub use writer::{AssignedWriter, WriterAdmission, WriterAssignment, WriterHandoffPin};
pub use policy::{claim, effective_holder, park, suspend_holding};
pub use watch::watch_deployment;
#[cfg(feature = "network")]
pub use network::{serve, serve_with, RemoteDirectory, ServeOptions};
#[cfg(feature = "dynamodb")]
pub use dynamo::{DynamoDirectory, DynamoTables};

/// Bumped by the directory on every applied replace; the condition every replace is checked against.
pub type Version = u64;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct MemberId(pub String);

impl MemberId {
    pub fn fresh() -> Self { Self(uuid::Uuid::new_v4().to_string()) }
    pub fn as_str(&self) -> &str { &self.0 }
}

impl std::fmt::Display for MemberId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str(&self.0) }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MemberRole { Node, Gateway, Controller }

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MemberState {
    /// Registered and warming; receives no placements.
    Joining,
    /// May hold, serve and receive placements.
    Eligible,
    /// Keeps and serves what it holds, receives nothing new, hands everything off.
    Draining,
    /// Holds nothing and has left.
    Retired,
    /// Its lease expired or it was confirmed suspect; everything it held is unheld.
    Dead,
}

/// A process assignment scoped to one compute member's lifetime.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemberRecord {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assigned_writer: Option<AssignedWriter>,
    pub id: MemberId,
    pub role: MemberRole,
    /// Where clients reach it: the pgwire address of a node or gateway.
    pub address: String,
    /// Where the cell reaches its agent: activation, park and handoff requests to a node.
    pub control_address: Option<String>,
    pub availability_zone: String,
    pub engine_version: String,
    pub lease_expires_at_ms: i64,
    pub state: MemberState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub drain_target_engine: Option<String>,
    /// Which nodes may hold what: a quarantined deployment is placed only on the isolation pool.
    pub pool: MemberPool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub storage_namespaces: Option<StorageNamespaces>,
    pub version: Version,
}

#[derive(Clone, Copy, Debug, Default, Hash, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MemberPool {
    #[default]
    General,
    Isolation,
}

impl MemberRecord {
    fn validate_replacement(&self, current: &Self) -> Result<()> {
        if self.availability_zone != current.availability_zone {
            return Err(Anomaly::incorrect("rtdb.directory/member-zone", "A member retains its enrolled availability zone"));
        }
        self.validate_writer_replacement(current)
    }

    pub fn is_live(&self, now_ms: i64) -> bool {
        matches!(self.state, MemberState::Joining | MemberState::Eligible | MemberState::Draining) && self.lease_expires_at_ms > now_ms
    }
    /// A holder counts only while this holds: a dead member's placements are unheld with no write to them.
    pub fn may_hold(&self, now_ms: i64) -> bool {
        self.role == MemberRole::Node && matches!(self.state, MemberState::Eligible | MemberState::Draining) && self.lease_expires_at_ms > now_ms
    }
    pub fn may_receive_placements(&self, now_ms: i64) -> bool {
        self.role == MemberRole::Node && self.state == MemberState::Eligible && self.lease_expires_at_ms > now_ms
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Lifecycle {
    Live,
    /// Activation crashed members repeatedly; placed only on the isolation pool.
    Quarantined,
    /// A regional recovery standby waits for signed activation publication.
    Restoring,
    /// The installation has released this cell's serving slot.
    Vacant,
    /// Fenced; its objects, log and keys are being destroyed.
    Deleting,
    /// A tombstone.
    Deleted,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlacementMove {
    pub request: uuid::Uuid,
    pub target: MemberId,
    pub expires_at_ms: i64,
}

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StorageNamespaces {
    pub objects: uuid::Uuid,
    pub keys: [u8; 32],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RegionalPlacement {
    pub epoch: NonZeroU64,
    pub operation: uuid::Uuid,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServingResidence {
    pub instance: uuid::Uuid,
    pub control_address: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RecoveryStandby {
    /// Position of the certified destination selection in activation.
    pub selection: NonZeroU64,
    pub operation: uuid::Uuid,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResidentIdle {
    pub epoch: u64,
    pub last_activity_at_ms: i64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeploymentRecord {
    /// Stable installation identity.
    pub id: String,
    /// The database name clients connect with, unique within the cell.
    pub name: String,
    pub org: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub install_attempt: Option<NonZeroU64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub regional_placement: Option<RegionalPlacement>,
    /// Outstanding process instances for this regional serving slot. An
    /// absent census forces expiry because older grants may be untracked.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub serving_residences: Option<Vec<ServingResidence>>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub recovery_enrollment_closed: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub recovery_standby: Option<RecoveryStandby>,
    #[serde(rename = "incarnation")]
    pub slot_generation: u64,
    pub lifecycle: Lifecycle,
    /// Directory placement epoch. The application stream owns the writer epoch.
    pub epoch: u64,
    pub holder: Option<MemberId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resident_idle: Option<ResidentIdle>,
    pub activation_crashes: u32,
    pub created_at_ms: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub placement_move: Option<PlacementMove>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub writer_handoff_pin: Option<WriterHandoffPin>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub storage_namespaces: Option<StorageNamespaces>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub engine_pin: Option<String>,
    pub disposal: Option<Box<DisposalReceipt>>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub application_retirement_requested: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub completed_application_checkpoint: Option<CompletedApplicationCheckpoint>,
    #[serde(skip_serializing_if = "Option::is_none")]
    application_checkpoint_recovery_revision: Option<u64>,
    pub version: Version,
}

/// The provider inventory shown empty by a serving disposal.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ServingInventory {
    LocalDirectory,
    S3VersionsAndUploads,
}

/// The cell's completed serving disposal, retained on the installation's tombstone.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DisposalReceipt {
    pub deployment: String,
    pub incarnation: u64,
    pub epoch: u64,
    pub journals_retired_at_ms: i64,
    pub key_withdrawn_at_ms: i64,
    pub serving_prefix_observed_empty_at_ms: i64,
    pub serving_inventory: ServingInventory,
}

impl DeploymentRecord {
    pub fn new(name: impl Into<String>, org: impl Into<String>, now_ms: i64) -> Self {
        Self {
            id: uuid::Uuid::new_v4().to_string(),
            name: name.into(),
            org: org.into(),
            install_attempt: None,
            regional_placement: None,
            serving_residences: None,
            recovery_enrollment_closed: false,
            recovery_standby: None,
            slot_generation: 1,
            lifecycle: Lifecycle::Live,
            epoch: 0,
            holder: None,
            resident_idle: None,
            activation_crashes: 0,
            created_at_ms: now_ms,
            placement_move: None,
            writer_handoff_pin: None,
            storage_namespaces: None,
            engine_pin: None,
            disposal: None,
            application_retirement_requested: false,
            completed_application_checkpoint: None,
            application_checkpoint_recovery_revision: None,
            version: 0,
        }
    }

    fn require_install_attempt(&self, attempt: Option<NonZeroU64>) -> Result<()> {
        if attempt.is_some() && self.install_attempt.is_some() && self.install_attempt != attempt {
            return Err(install_attempt_changed());
        }
        Ok(())
    }

    pub fn is_resident_idle(&self) -> bool {
        self.holder.is_some() && self.resident_idle.is_some_and(|idle| idle.epoch == self.epoch) && self.writer_pool().is_some()
    }

    pub fn writer_pool(&self) -> Option<MemberPool> {
        if self.recovery_enrollment_closed { return None; }
        match self.lifecycle {
            Lifecycle::Live => Some(MemberPool::General),
            Lifecycle::Quarantined => Some(MemberPool::Isolation),
            _ => None,
        }
    }

    pub fn may_pin_engine(&self) -> bool {
        self.writer_pool().is_some()
    }

    pub fn permits_engine(&self, member: &MemberRecord) -> bool {
        self.engine_pin.as_deref().is_none_or(|pin| member.engine_version == pin)
    }

    pub fn may_hold_on(&self, member: &MemberRecord, now_ms: i64) -> bool {
        self.writer_pool() == Some(member.pool) && self.permits_engine(member) && member.may_hold(now_ms)
    }

    pub fn may_place_on(&self, member: &MemberRecord, now_ms: i64) -> bool {
        self.writer_pool() == Some(member.pool) && self.permits_engine(member) && member.may_receive_placements(now_ms)
    }

    pub fn active_move(&self, now_ms: i64) -> Option<&PlacementMove> {
        self.placement_move.as_ref().filter(|reservation| reservation.expires_at_ms > now_ms)
    }

    pub fn has_current_writer_handoff_pin(&self) -> bool {
        self.writer_handoff_pin.as_ref().is_some_and(|pin| pin.holds(self))
    }

    fn displaced_writer_pin(&self, next: &Self) -> Option<&WriterHandoffPin> {
        self.writer_handoff_pin.as_ref().filter(|pin| pin.holds(self) && !pin.holds(next))
    }

    /// The affinity key of a residence, stable across writer epochs.
    pub fn storage_identity(&self) -> String { format!("{}/{}", self.id, self.slot_generation) }
}

/// The outcome of a conditional replace.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Cas<T> {
    /// The replace applied; this is the stored record, with its new version.
    Applied(T),
    /// The version did not match; this is the current record, absent if there is none.
    Conflict(Option<T>),
}

impl<T> Cas<T> {
    pub fn applied(self) -> Option<T> { match self { Self::Applied(value) => Some(value), Self::Conflict(_) => None } }
}

/// The outcome of a conditional deployment replace.
///
/// Unlike `Result<Cas<T>>`, every failure tells the caller whether the
/// directory definitely refused the write (`Refused`) or lost the reply after
/// the write may already have applied (`Unknown`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReplaceOutcome<T = DeploymentRecord> {
    /// The replace applied; this is the stored record, with its new version.
    Applied(T),
    /// The version did not match; this is the current record, absent if there is none.
    Conflict(Option<T>),
    /// The directory definitely did not apply the replace.
    Refused(Anomaly),
    /// The replace was submitted without a definite reply, so it may or may not have applied.
    Unknown(Anomaly),
}

impl<T> ReplaceOutcome<T> {
    pub fn applied(self) -> Option<T> {
        match self {
            Self::Applied(value) => Some(value),
            Self::Conflict(_) | Self::Refused(_) | Self::Unknown(_) => None,
        }
    }

    pub fn into_cas(self) -> Result<Cas<T>> {
        match self {
            Self::Applied(value) => Ok(Cas::Applied(value)),
            Self::Conflict(current) => Ok(Cas::Conflict(current)),
            Self::Refused(error) | Self::Unknown(error) => Err(error),
        }
    }

    pub fn into_applied(self) -> Result<Option<T>> {
        self.into_cas().map(Cas::applied)
    }

    pub fn refused(self) -> Option<Anomaly> {
        match self {
            Self::Refused(error) => Some(error),
            _ => None,
        }
    }

    pub fn unknown(self) -> Option<Anomaly> {
        match self {
            Self::Unknown(error) => Some(error),
            _ => None,
        }
    }
}

mod placement_capacity;
pub use placement_capacity::{CapacityChange, CommittedPlacement, PlacementAdmission, PlacementCapacityState, PlacementPair, PlacementResources, PlacementTransition, RouteOutcome, WarmPlacement, WarmPlacementPage};

#[async_trait]
pub trait Directory: Send + Sync {
    async fn warm_placements(&self, _member: &MemberId, _after: Option<&str>) -> Result<WarmPlacementPage> {
        Ok(WarmPlacementPage::default())
    }

    async fn warm_candidates(&self, deployment: &str, incarnation: u64) -> Result<Vec<MemberId>> {
        Ok(self.capacity_state().await?.warm_candidates(deployment, incarnation))
    }

    async fn capacity_worker_is_draining(&self, member: &MemberId) -> Result<bool> {
        Ok(self.capacity_state().await?.draining.contains(member))
    }

    async fn sharded_capacity_signal(&self) -> Result<Option<[u64; CAPACITY_SIGNAL_SHARDS]>> { Ok(None) }

    async fn capacity_state(&self) -> Result<PlacementCapacityState> { Ok(PlacementCapacityState::default()) }
    async fn committed_placement(&self, _deployment: &str, _incarnation: u64) -> Result<Option<CommittedPlacement>> {
        Ok(None)
    }
    async fn change_capacity(&self, _change: CapacityChange) -> Result<bool> { Err(capacity_unsupported()) }
    async fn capacity_admission(&self, _deployment: &str, _incarnation: u64, _member: &MemberId) -> Result<Option<PlacementAdmission>> {
        Err(capacity_unsupported())
    }
    async fn claim_with_capacity(&self, _record: DeploymentRecord, _expected: Version, _revision: u64) -> ReplaceOutcome<DeploymentRecord> {
        ReplaceOutcome::Refused(capacity_unsupported())
    }
    async fn receiver_clock(&self, _domain: uuid::Uuid) -> Result<Option<ReceiverClockSample>> {
        Err(Anomaly::unsupported("rtdb.directory/clock-authority", "The directory has no receiver clock authority"))
    }
    async fn publish_receiver_clock(&self, _domain: uuid::Uuid, _publisher: uuid::Uuid, _observation: rtdb_types::Timestamp) -> Result<()> {
        Err(Anomaly::unsupported("rtdb.directory/clock-authority", "The directory has no receiver clock authority"))
    }
    /// Stores a new deployment; refuses if its id or name is taken.
    async fn create_deployment(&self, record: DeploymentRecord) -> Result<DeploymentRecord>;
    async fn deployment_occupancy(&self) -> Result<u64> {
        Err(Anomaly::unsupported("rtdb.directory/occupancy", "The directory has no deployment occupancy authority"))
    }
    async fn admit_deployment(&self, _record: DeploymentRecord, _limit: u64) -> Result<DeploymentRecord> {
        Err(Anomaly::unsupported("rtdb.directory/occupancy", "The directory has no deployment occupancy authority"))
    }
    /// A full cell closes this name's attempt before reporting that admission can move elsewhere.
    async fn admit_fleet_deployment(&self, _record: DeploymentRecord, _limit: u64, _attempt: NonZeroU64) -> Result<DeploymentRecord> {
        Err(Anomaly::unsupported("rtdb.directory/occupancy", "The directory has no fleet admission authority"))
    }
    /// Admits an exact archive installation while leaving unfilled attempts open for retry.
    async fn admit_archive_alias(&self, _record: DeploymentRecord, _limit: u64, _attempt: NonZeroU64) -> Result<DeploymentRecord> {
        Err(Anomaly::unsupported("rtdb.directory/occupancy", "The directory has no archive admission authority"))
    }
    async fn fleet_creation_closed(&self, _name: &str, _attempt: NonZeroU64) -> Result<bool> {
        Err(Anomaly::unsupported("rtdb.directory/occupancy", "The directory has no fleet admission authority"))
    }
    /// Reoccupies a tombstone's slot if the exact record and available headroom permit it.
    async fn admit_replacement(&self, _record: DeploymentRecord, _expected: Version, _limit: u64) -> ReplaceOutcome<DeploymentRecord> {
        ReplaceOutcome::Refused(Anomaly::unsupported("rtdb.directory/occupancy", "The directory has no replacement admission authority"))
    }
    async fn deployment(&self, id: &str) -> Result<Option<DeploymentRecord>>;
    async fn deployment_by_name(&self, name: &str) -> Result<Option<DeploymentRecord>>;
    async fn deployments(&self) -> Result<Vec<DeploymentRecord>>;
    /// Takes up to 64 due parked placements in this storage scope and defers their next probe.
    /// Returned records are observations. A maintenance claim must still compare the exact placement.
    async fn take_application_checkpoint_probes(&self, _namespaces: StorageNamespaces, _now: i64) -> Result<Vec<ApplicationCheckpointProbe>> {
        Err(Anomaly::unsupported("rtdb.directory/application-checkpoints", "The directory has no application checkpoint schedule"))
    }
    /// Completes the claimed probe if it still belongs to the exact observed directory revision.
    async fn complete_application_checkpoint_probe(&self, _id: &str, _expected: Version, _claim: uuid::Uuid, _activation_revision: u64) -> Result<bool> {
        Err(Anomaly::unsupported("rtdb.directory/application-checkpoints", "The directory has no application checkpoint schedule"))
    }
    /// Takes up to 64 retirement requests in this storage scope and defers their next attempt.
    /// A returned request still requires a matching signed retirement before any disposal.
    async fn take_application_retirements(&self, _namespaces: StorageNamespaces, _now: i64) -> Result<Vec<DeploymentRecord>> {
        Err(Anomaly::unsupported("rtdb.directory/application-retirements", "The directory has no application retirement schedule"))
    }
    /// Every deployment whose holder field names this member, whatever the member's liveness.
    async fn deployments_held_by(&self, member: &MemberId) -> Result<Vec<DeploymentRecord>>;
    /// Replaces the record with `record` only if the stored version is `expected`; the stored version becomes `expected + 1`.
    /// The name of a deployment never changes.
    async fn replace_deployment(&self, record: DeploymentRecord, expected: Version) -> ReplaceOutcome<DeploymentRecord>;
    /// Commits a commissioned writer claim only while that same incarnation admits placements.
    /// The member check and the placement write must be ordered in one backend operation.
    async fn claim_owned_deployment(&self, _record: DeploymentRecord, _expected: Version, _writer: &WriterAssignment) -> ReplaceOutcome<DeploymentRecord> {
        ReplaceOutcome::Refused(Anomaly::unsupported("rtdb.directory/writer-claim", "The directory has no atomic owned writer claim"))
    }
    /// Releases the exact successor pin after the caller reads signed terminal custody evidence.
    async fn clear_writer_handoff_pin(&self, _deployment: &str, _expected: Version, _pin: &WriterHandoffPin) -> ReplaceOutcome<DeploymentRecord> {
        ReplaceOutcome::Refused(Anomaly::unsupported("rtdb.directory/writer-handoff-pin", "The directory has no exact writer handoff release"))
    }
    /// Advances the exact pin after the caller certifies a repaired successor's current replay.
    async fn repin_writer_handoff(&self, _deployment: &str, _expected: Version, _previous: &WriterHandoffPin, _replacement: &WriterHandoffPin) -> ReplaceOutcome<DeploymentRecord> {
        ReplaceOutcome::Refused(Anomaly::unsupported("rtdb.directory/writer-handoff-pin", "The directory has no exact writer handoff repin"))
    }

    async fn register_member(&self, record: MemberRecord) -> Result<MemberRecord>;
    async fn member(&self, id: &MemberId) -> Result<Option<MemberRecord>>;
    async fn members(&self) -> Result<Vec<MemberRecord>>;
    async fn replace_member(&self, record: MemberRecord, expected: Version) -> Result<Cas<MemberRecord>>;

    /// Starts the backend's shared feed on demand, when supported.
    fn change_feed(&self) -> Option<&ChangeFeed> { None }

    /// Every deployment record applied from now on, as the backend learns of it; `None` if this backend has no feed, and its watches poll.
    /// A receiver sees each record's versions in order, possibly late; it may miss some, and then sees `RecvError::Lagged` or a later version only.
    /// Called within a Tokio runtime, since a backend may start following its source on the first call.
    fn deployment_changes(&self) -> Option<tokio::sync::broadcast::Receiver<DeploymentRecord>> { self.change_feed().map(ChangeFeed::subscribe) }
}

fn capacity_unsupported() -> Anomaly {
    Anomaly::unsupported("rtdb.directory/placement-capacity", "The directory has no protected placement authority")
}

pub fn now_ms() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|elapsed| elapsed.as_millis() as i64).unwrap_or(0)
}

pub fn exists(what: &str, key: &str) -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, "rtdb.directory/exists", format!("{what} already exists: {key}")).with_context("key", key.into())
}


mod receiver_clock;
mod receiver_clock_step;
pub use receiver_clock::ReceiverClockSample;
use receiver_clock::CLOCK_PREFIX;

fn occupies_slot(record: &DeploymentRecord) -> bool {
    !matches!(record.lifecycle, Lifecycle::Vacant | Lifecycle::Deleted)
}

fn occupancy_changed(previous: Option<&DeploymentRecord>, next: &DeploymentRecord) -> i64 {
    i64::from(occupies_slot(next)) - i64::from(previous.is_some_and(occupies_slot))
}

fn cell_full() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/cell-full", "The cell is at its deployment limit")
}

fn replacement_without_new_slot() -> Anomaly {
    Anomaly::incorrect("rtdb.directory/replacement-admission", "Replacement admission requires a tombstone and a new occupied residence")
}

fn creation_closed() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/cell-admission-closed", "The cell closed this creation attempt")
}

fn install_attempt_changed() -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, "rtdb.directory/install-attempt", "The deployment's initial admission attempt is immutable")
}

const OCCUPANCY_KEY: &str = "~cell-occupancy";
const OCCUPANCY_SHARD_PREFIX: &str = "~cell-slot-";
const CAPACITY_KEY: &str = "~placement-capacity";
#[cfg(feature = "dynamodb")]
const CAPACITY_ROUTE_PREFIX: &str = "~cell-slot-capacity-route/";
#[cfg(feature = "dynamodb")]
const CAPACITY_WORKER_PREFIX: &str = "~cell-slot-capacity-worker/";
const CAPACITY_SIGNAL_SHARDS: usize = 8;
const WARM_PLACEMENT_PREFIX: &str = "~warm-placement/";

fn reserved_deployment_name(name: &str) -> bool {
    name == OCCUPANCY_KEY || name == CAPACITY_KEY || name.starts_with(CLOCK_PREFIX)
        || name.starts_with(OCCUPANCY_SHARD_PREFIX) || name.starts_with(WARM_PLACEMENT_PREFIX)
}

pub fn require_deployment_name(name: &str) -> Result<()> {
    if reserved_deployment_name(name) {
        return Err(Anomaly::incorrect("rtdb.directory/name", "The name is reserved for the directory"));
    }
    Ok(())
}

#[derive(Clone, Copy)]
enum DeploymentWrite<'a> {
    Ordinary,
    FillSlot(u64),
    OwnedClaim(&'a WriterAssignment),
    CapacityClaim(u64),
    UpdateWriterPin,
}

impl<'a> DeploymentWrite<'a> {
    fn limit(self) -> Option<u64> {
        match self { Self::FillSlot(limit) => Some(limit), _ => None }
    }

    fn writer(self) -> Option<&'a WriterAssignment> {
        match self { Self::OwnedClaim(writer) => Some(writer), _ => None }
    }
}

fn pinned_handoff() -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, "rtdb.directory/writer-handoff-pin", "The signed writer handoff still holds this placement")
}

fn writer_handoff_update(current: Result<Option<DeploymentRecord>>, expected: Version, previous: &WriterHandoffPin, replacement: Option<&WriterHandoffPin>)
    -> std::result::Result<DeploymentRecord, ReplaceOutcome<DeploymentRecord>>
{
    let Some(mut record) = current.map_err(ReplaceOutcome::Refused)? else { return Err(ReplaceOutcome::Conflict(None)); };
    if record.version != expected { return Err(ReplaceOutcome::Conflict(Some(record))); }
    if record.writer_handoff_pin.as_ref() != Some(previous) { return Err(ReplaceOutcome::Refused(pinned_handoff())); }
    record.writer_handoff_pin = replacement.cloned();
    Ok(record)
}

fn recovery_enrollment_conflict() -> Anomaly {
    Anomaly::incorrect("rtdb.directory/recovery-enrollment", "The recovery source has closed serving residence enrollment")
}

fn require_deployment_update(current: &DeploymentRecord, next: &DeploymentRecord, write: DeploymentWrite<'_>) -> Result<()> {
    if current.install_attempt != next.install_attempt {
        return Err(install_attempt_changed());
    }
    let regional_changed = current.regional_placement != next.regional_placement;
    let standby_changed = current.recovery_standby != next.recovery_standby;
    let source_enrollment_changed = current.recovery_enrollment_closed != next.recovery_enrollment_closed;
    if next.recovery_enrollment_closed {
        let census_shrinks = match (&current.serving_residences, &next.serving_residences) {
            (Some(prior), Some(remaining)) => remaining.iter().all(|member| prior.contains(member)),
            (None, None) => true,
            _ => false,
        };
        if regional_changed || standby_changed || current.slot_generation != next.slot_generation
            || current.storage_namespaces != next.storage_namespaces || next.holder.is_some()
            || next.resident_idle.is_some() || next.placement_move.is_some() || !census_shrinks
            || source_enrollment_changed && (current.writer_pool().is_none() || current.install_attempt.is_none()
                || current.serving_residences.is_none() || current.lifecycle != next.lifecycle
                || current.epoch.checked_add(1) != Some(next.epoch)
                || current.serving_residences != next.serving_residences)
        {
            return Err(recovery_enrollment_conflict());
        }
    } else if source_enrollment_changed
        && (current.lifecycle != Lifecycle::Vacant || !(regional_changed || standby_changed))
    {
        return Err(recovery_enrollment_conflict());
    }

    if regional_changed {
        let newer = next.regional_placement.is_some_and(|next| !next.operation.is_nil()
            && current.regional_placement.is_none_or(|current| next.epoch > current.epoch));
        if current.lifecycle != Lifecycle::Vacant || !matches!(next.lifecycle, Lifecycle::Vacant | Lifecycle::Restoring) || !newer {
            return Err(Anomaly::incorrect("rtdb.directory/regional-placement", "The next regional reservation requires a vacant slot and a newer placement epoch"));
        }
    }
    if standby_changed {
        let newer = next.recovery_standby.is_some_and(|next| !next.operation.is_nil()
            && current.recovery_standby.is_none_or(|current| next.selection > current.selection));
        if current.lifecycle != Lifecycle::Vacant || !matches!(next.lifecycle, Lifecycle::Vacant | Lifecycle::Restoring)
            || current.regional_placement.is_some() || next.regional_placement.is_some() || next.install_attempt.is_none()
            || next.holder.is_some() || current.application_retirement_requested || !newer
        {
            return Err(Anomaly::incorrect("rtdb.directory/recovery-standby", "A recovery standby requires a vacant slot and a newer destination selection"));
        }
    }
    if current.lifecycle == Lifecycle::Vacant && current.application_retirement_requested
        && !(next.lifecycle == Lifecycle::Deleted || next.lifecycle == Lifecycle::Vacant
            && next.application_retirement_requested && current.regional_placement == next.regional_placement)
    {
        return Err(Anomaly::incorrect("rtdb.directory/vacancy", "The vacant placement is reserved for custody settlement"));
    }
    if current.lifecycle == Lifecycle::Vacant && occupies_slot(next)
        && (next.lifecycle != Lifecycle::Restoring || !(regional_changed || standby_changed) || write.limit().is_none())
    {
        return Err(replacement_without_new_slot());
    }
    if next.lifecycle == Lifecycle::Vacant && (next.holder.is_some() || next.disposal.is_some()
        || next.placement_move.is_some() || next.resident_idle.is_some())
    {
        return Err(Anomaly::incorrect("rtdb.directory/vacancy", "A vacant placement has no holder, movement or disposal receipt"));
    }
    let previous = current.writer_handoff_pin.as_ref();
    let proposed = next.writer_handoff_pin.as_ref();
    if matches!(write, DeploymentWrite::UpdateWriterPin) {
        let previous = previous.ok_or_else(pinned_handoff)?;
        return proposed.is_none_or(|replacement| {
            replacement.advances(previous) && !previous.holds(current) && replacement.holds(current)
                && current.writer_pool().is_some() && !current.is_resident_idle() && current.placement_move.is_none()
                && !current.application_retirement_requested
        }).then_some(()).ok_or_else(pinned_handoff);
    }
    if let Some(pin) = previous {
        if proposed != Some(pin) || current.slot_generation != next.slot_generation
            || current.lifecycle != next.lifecycle || current.storage_namespaces != next.storage_namespaces
            || next.application_retirement_requested
        {
            return Err(pinned_handoff());
        }
        if pin.holds(current) {
            let failover = next.holder.is_some() && next.holder != current.holder
                && current.epoch.checked_add(1) == Some(next.epoch);
            if (!pin.holds(next) && !failover)
                || next.resident_idle.is_some() || next.placement_move.is_some()
                || current.engine_pin != next.engine_pin
            {
                return Err(pinned_handoff());
            }
        }
    } else if let Some(pin) = proposed
        && (!pin.valid() || pin.source_epoch.checked_add(2) != Some(pin.target_epoch)
            || !pin.holds(current) || !pin.holds(next)
            || current.slot_generation != next.slot_generation || current.lifecycle != next.lifecycle
            || next.writer_pool().is_none() || next.is_resident_idle() || next.placement_move.is_some()
            || next.application_retirement_requested)
    {
        return Err(pinned_handoff());
    }
    Ok(())
}

/// A single-process directory with an optional durable local state file.
#[derive(Default)]
pub struct MemoryDirectory {
    state: Mutex<MemoryState>,
    changes: ChangeFeed,
    file: Option<state_file::StateFile>,
}

#[derive(Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct MemoryState {
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    receiver_clocks: BTreeMap<uuid::Uuid, ReceiverClockSample>,
    #[serde(default, skip_serializing_if = "PlacementCapacityState::is_unused")]
    capacity: PlacementCapacityState,
    #[serde(skip)]
    warm_by_worker: BTreeMap<MemberId, BTreeSet<String>>,
    deployments: BTreeMap<String, Box<DeploymentRecord>>,
    #[serde(skip)]
    occupancy: u64,
    names: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    closed_creations: BTreeMap<String, NonZeroU64>,
    #[serde(skip)]
    held: BTreeMap<MemberId, BTreeSet<String>>,
    #[serde(skip)]
    application_work: ApplicationWorkIndex,
    members: BTreeMap<MemberId, MemberRecord>,
    #[serde(skip)]
    failed: bool,
}

impl MemoryState {
    fn index_warm_placement(&mut self, deployment: &str, previous: BTreeSet<MemberId>) {
        let current = self.capacity.warm_targets(deployment);
        for worker in previous.difference(&current) {
            if let Some(deployments) = self.warm_by_worker.get_mut(worker) {
                deployments.remove(deployment);
                if deployments.is_empty() { self.warm_by_worker.remove(worker); }
            }
        }
        for worker in current.difference(&previous) {
            self.warm_by_worker.entry(worker.clone()).or_default().insert(deployment.to_owned());
        }
    }

    fn store_deployment(&mut self, record: &DeploymentRecord) {
        let previous = self.deployments.insert(record.id.clone(), Box::new(record.clone()));
        self.occupancy = self.occupancy.checked_add_signed(occupancy_changed(previous.as_deref(), record))
            .expect("directory occupancy");
        self.application_work.replace(previous.as_deref(), record, now_ms());
    }
}

impl MemoryDirectory {
    pub fn new() -> Arc<Self> { Arc::new(Self::default()) }

    pub fn initialize(root: &Path) -> Result<()> {
        state_file::StateFile::lock(root)?.initialize()
    }

    pub fn open(root: &Path) -> Result<Arc<Self>> {
        let file = state_file::StateFile::lock(root)?;
        let mut state = file.load()?;
        let now = now_ms();
        let routes: Vec<_> = state.capacity.routes.keys().cloned().collect();
        for deployment in routes { state.index_warm_placement(&deployment, BTreeSet::new()); }
        for deployment in state.deployments.values() {
            state.occupancy += u64::from(occupies_slot(deployment));
            if let Some(holder) = &deployment.holder {
                state.held.entry(holder.clone()).or_default().insert(deployment.id.clone());
            }
            state.application_work.replace(None, deployment, now);
        }
        Ok(Arc::new(Self { state: Mutex::new(state), changes: ChangeFeed::default(), file: Some(file) }))
    }

    fn state(&self) -> Result<parking_lot::MutexGuard<'_, MemoryState>> {
        let state = self.state.lock();
        if state.failed {
            return Err(Anomaly::new(
                AnomalyCategory::Unavailable,
                "rtdb.directory/state-uncertain",
                "The local directory must be reopened after a state write failed",
            ));
        }
        Ok(state)
    }

    fn persist(&self, state: &mut MemoryState) -> Result<()> {
        if let Some(file) = &self.file && let Err(error) = file.save(state) {
            state.failed = true;
            return Err(error);
        }
        Ok(())
    }
    fn insert_deployment(&self, mut record: DeploymentRecord, limit: Option<u64>, attempt: Option<NonZeroU64>, close_on_full: bool) -> Result<DeploymentRecord> {
        if record.writer_handoff_pin.is_some() { return Err(pinned_handoff()); }
        let mut state = self.state()?;
        require_deployment_name(&record.name)?;
        if state.capacity.default_demand.is_some() && record.holder.is_some() {
            return Err(placement_capacity::contended());
        }
        record.require_install_attempt(attempt)?;
        if state.deployments.contains_key(&record.id) {
            return Err(exists("Deployment", &record.id));
        }
        if state.names.contains_key(&record.name) { return Err(exists("Deployment name", &record.name)); }
        if let Some(attempt) = attempt
            && state.closed_creations.get(&record.name).is_some_and(|closed| *closed >= attempt)
        {
            return Err(creation_closed());
        }
        if occupies_slot(&record) && limit.is_some_and(|limit| state.occupancy >= limit) {
            if close_on_full && let Some(attempt) = attempt {
                state.closed_creations.insert(record.name, attempt);
                self.persist(&mut state)?;
                return Err(creation_closed());
            }
            return Err(cell_full());
        }
        record.version = 1;
        state.closed_creations.remove(&record.name);
        state.names.insert(record.name.clone(), record.id.clone());
        if let Some(holder) = &record.holder {
            state.held.entry(holder.clone()).or_default().insert(record.id.clone());
        }
        state.store_deployment(&record);
        self.persist(&mut state)?;
        self.changes.publish(record.clone());
        Ok(record)
    }

    fn replace_record(&self, mut record: DeploymentRecord, expected: Version, write: DeploymentWrite<'_>) -> ReplaceOutcome<DeploymentRecord> {
        let mut state = match self.state() {
            Ok(state) => state,
            Err(error) => return ReplaceOutcome::Refused(error),
        };
        if let Some(writer) = write.writer()
            && let Err(error) = writer.require_claim(&record, state.members.get(&writer.member()))
        {
            return ReplaceOutcome::Refused(error);
        }
        let MemoryState { deployments, occupancy, held, members, capacity, .. } = &mut *state;
        let Some(current) = deployments.get(&record.id) else { return ReplaceOutcome::Conflict(None); };
        if current.version != expected { return ReplaceOutcome::Conflict(Some(current.as_ref().clone())); }
        let opens_holder = (record.holder != current.holder || record.epoch > current.epoch)
            && record.holder.is_some() && record.resident_idle.is_none();
        if let DeploymentWrite::CapacityClaim(revision) = write {
            let now = now_ms();
            let valid = record.holder.as_ref().is_some_and(|holder| {
                capacity.admission(current, holder, members, now).is_some_and(|admission| admission.revision == revision)
                    && crate::claim(current, holder, members, now).is_some_and(|mut claimed| {
                        claimed.storage_namespaces = members.get(holder).and_then(|member| member.storage_namespaces);
                        claimed == record
                    })
            });
            if !valid { return ReplaceOutcome::Refused(placement_capacity::contended()); }
        } else if capacity.default_demand.is_some() && opens_holder {
            return ReplaceOutcome::Refused(placement_capacity::contended());
        }
        if let Some(limit) = write.limit() {
            if occupancy_changed(Some(current), &record) != 1 {
                return ReplaceOutcome::Refused(replacement_without_new_slot());
            }
            if *occupancy >= limit { return ReplaceOutcome::Refused(cell_full()); }
        }
        if current.name != record.name {
            return ReplaceOutcome::Refused(Anomaly::incorrect("rtdb.directory/rename", "A deployment's name never changes"));
        }
        if let Err(error) = require_deployment_update(current, &record, write) { return ReplaceOutcome::Refused(error); }
        if current.displaced_writer_pin(&record).is_some_and(|pin| {
            members.get(&pin.target).is_some_and(|member| current.may_hold_on(member, now_ms()))
        }) {
            return ReplaceOutcome::Refused(pinned_handoff());
        }
        if current.holder != record.holder {
            if let Some(previous) = current.holder.clone()
                && let Some(existing) = held.get_mut(&previous)
            {
                existing.remove(&record.id);
                if existing.is_empty() { held.remove(&previous); }
            }
            if let Some(holder) = &record.holder {
                held.entry(holder.clone()).or_default().insert(record.id.clone());
            }
        }
        record.version = expected + 1;
        state.store_deployment(&record);
        if let Err(error) = self.persist(&mut state) {
            return ReplaceOutcome::Unknown(error);
        }
        self.changes.publish(record.clone());
        ReplaceOutcome::Applied(record)
    }
}

#[async_trait]
impl Directory for MemoryDirectory {
    async fn warm_placements(&self, member: &MemberId, after: Option<&str>) -> Result<WarmPlacementPage> {
        use std::ops::Bound::{Excluded, Unbounded};
        const PAGE_SIZE: usize = 8;
        let state = self.state()?;
        let Some(deployments) = state.warm_by_worker.get(member) else { return Ok(WarmPlacementPage::default()); };
        let now = now_ms();
        let mut page = WarmPlacementPage::default();
        let mut ids = deployments.range::<str, _>((after.map_or(Unbounded, Excluded), Unbounded));
        for id in ids.by_ref().take(PAGE_SIZE) {
            page.after = Some(id.clone());
            if let Some(record) = state.deployments.get(id)
                && let Some(demand) = state.capacity.warm_demand(record, member, &state.members, now)
            {
                page.placements.push(WarmPlacement { record: record.as_ref().clone(), demand });
            }
        }
        if ids.next().is_none() { page.after = None; }
        Ok(page)
    }

    async fn capacity_worker_is_draining(&self, member: &MemberId) -> Result<bool> {
        Ok(self.state()?.capacity.draining.contains(member))
    }

    async fn capacity_state(&self) -> Result<PlacementCapacityState> {
        Ok(self.state()?.capacity.clone())
    }

    async fn committed_placement(&self, deployment: &str, incarnation: u64) -> Result<Option<CommittedPlacement>> {
        let state = self.state()?;
        Ok(state.deployments.get(deployment).filter(|record| record.slot_generation == incarnation)
            .and_then(|_| state.capacity.committed_placement(deployment, incarnation)))
    }

    async fn warm_candidates(&self, deployment: &str, incarnation: u64) -> Result<Vec<MemberId>> {
        Ok(self.state()?.capacity.warm_candidates(deployment, incarnation))
    }

    async fn change_capacity(&self, change: CapacityChange) -> Result<bool> {
        let mut state = self.state()?;
        let deployment = match &change {
            CapacityChange::Propose { deployment, .. } | CapacityChange::Forget { deployment, .. }
            | CapacityChange::SettleRoute { deployment, .. } | CapacityChange::Pin { deployment, .. } => Some(deployment.clone()),
            CapacityChange::Confirm { .. } | CapacityChange::Discard { .. } => state.capacity.pending.as_ref().map(|pending| pending.deployment.clone()),
            _ => None,
        };
        let previous = deployment.as_ref().map(|deployment| state.capacity.warm_targets(deployment));
        let MemoryState { capacity, deployments, members, .. } = &mut *state;
        if !capacity.apply(change, deployments, members, now_ms())? { return Ok(false); }
        if let Some((deployment, previous)) = deployment.zip(previous) { state.index_warm_placement(&deployment, previous); }
        self.persist(&mut state)?;
        Ok(true)
    }

    async fn capacity_admission(&self, deployment: &str, incarnation: u64, member: &MemberId) -> Result<Option<PlacementAdmission>> {
        let state = self.state()?;
        Ok(state.deployments.get(deployment).filter(|record| record.slot_generation == incarnation)
            .and_then(|record| state.capacity.admission(record, member, &state.members, now_ms())))
    }

    async fn claim_with_capacity(&self, record: DeploymentRecord, expected: Version, revision: u64) -> ReplaceOutcome<DeploymentRecord> {
        self.replace_record(record, expected, DeploymentWrite::CapacityClaim(revision))
    }

    async fn receiver_clock(&self, domain: uuid::Uuid) -> Result<Option<ReceiverClockSample>> {
        Ok(self.state()?.receiver_clocks.get(&domain).copied())
    }

    async fn publish_receiver_clock(&self, domain: uuid::Uuid, publisher: uuid::Uuid, observation: rtdb_types::Timestamp) -> Result<()> {
        let mut state = self.state()?;
        let previous = state.receiver_clocks.get(&domain).copied();
        if let Some(sample) = ReceiverClockSample::advance(previous, domain, publisher, observation)? {
            state.receiver_clocks.insert(domain, sample);
            self.persist(&mut state)?;
        }
        Ok(())
    }

    async fn create_deployment(&self, record: DeploymentRecord) -> Result<DeploymentRecord> {
        self.insert_deployment(record, None, None, false)
    }

    async fn deployment_occupancy(&self) -> Result<u64> { Ok(self.state()?.occupancy) }

    async fn admit_deployment(&self, record: DeploymentRecord, limit: u64) -> Result<DeploymentRecord> {
        self.insert_deployment(record, Some(limit), None, false)
    }

    async fn admit_fleet_deployment(&self, record: DeploymentRecord, limit: u64, attempt: NonZeroU64) -> Result<DeploymentRecord> {
        self.insert_deployment(record, Some(limit), Some(attempt), true)
    }

    async fn admit_archive_alias(&self, record: DeploymentRecord, limit: u64, attempt: NonZeroU64) -> Result<DeploymentRecord> {
        self.insert_deployment(record, Some(limit), Some(attempt), false)
    }

    async fn fleet_creation_closed(&self, name: &str, attempt: NonZeroU64) -> Result<bool> {
        Ok(self.state()?.closed_creations.get(name).is_some_and(|closed| *closed >= attempt))
    }

    async fn deployment(&self, id: &str) -> Result<Option<DeploymentRecord>> { Ok(self.state()?.deployments.get(id).map(Box::as_ref).cloned()) }
    async fn deployment_by_name(&self, name: &str) -> Result<Option<DeploymentRecord>> {
        if reserved_deployment_name(name) { return Ok(None); }
        let state = self.state()?;
        Ok(state.names.get(name).and_then(|id| state.deployments.get(id)).map(Box::as_ref).cloned())
    }
    async fn deployments(&self) -> Result<Vec<DeploymentRecord>> { Ok(self.state()?.deployments.values().map(Box::as_ref).cloned().collect()) }
    async fn take_application_checkpoint_probes(&self, namespaces: StorageNamespaces, now: i64) -> Result<Vec<ApplicationCheckpointProbe>> {
        let mut state = self.state()?;
        let probes = state.application_work.take_due(ApplicationWork::Checkpoint, namespaces, now);
        Ok(probes.into_iter().map(|(id, claim)| ApplicationCheckpointProbe {
            record: state.deployments[&id].as_ref().clone(),
            claim,
        }).collect())
    }
    async fn complete_application_checkpoint_probe(&self, id: &str, expected: Version, claim: uuid::Uuid, activation_revision: u64) -> Result<bool> {
        let mut state = self.state()?;
        if !state.application_work.owns_checkpoint_probe(id, claim) { return Ok(false); }
        let Some(completed) = state.deployments.get(id).and_then(|record| record.complete_application_checkpoint_probe(expected, activation_revision))
            else { return Ok(false); };
        state.store_deployment(&completed);
        self.persist(&mut state)?;
        self.changes.publish(completed);
        Ok(true)
    }
    async fn take_application_retirements(&self, namespaces: StorageNamespaces, now: i64) -> Result<Vec<DeploymentRecord>> {
        let mut state = self.state()?;
        let ids = state.application_work.take_due(ApplicationWork::Retirement, namespaces, now);
        Ok(ids.into_iter().map(|(id, _)| state.deployments[&id].as_ref().clone()).collect())
    }
    async fn deployments_held_by(&self, member: &MemberId) -> Result<Vec<DeploymentRecord>> {
        let state = self.state()?;
        Ok(state.held.get(member).into_iter().flatten().map(|id| state.deployments[id].as_ref().clone()).collect())
    }
    async fn replace_deployment(&self, record: DeploymentRecord, expected: Version) -> ReplaceOutcome<DeploymentRecord> {
        self.replace_record(record, expected, DeploymentWrite::Ordinary)
    }

    async fn claim_owned_deployment(&self, record: DeploymentRecord, expected: Version, writer: &WriterAssignment) -> ReplaceOutcome<DeploymentRecord> {
        self.replace_record(record, expected, DeploymentWrite::OwnedClaim(writer))
    }

    async fn clear_writer_handoff_pin(&self, deployment: &str, expected: Version, pin: &WriterHandoffPin) -> ReplaceOutcome<DeploymentRecord> {
        match writer_handoff_update(self.deployment(deployment).await, expected, pin, None) {
            Ok(record) => self.replace_record(record, expected, DeploymentWrite::UpdateWriterPin),
            Err(outcome) => outcome,
        }
    }

    async fn repin_writer_handoff(&self, deployment: &str, expected: Version, previous: &WriterHandoffPin, replacement: &WriterHandoffPin) -> ReplaceOutcome<DeploymentRecord> {
        match writer_handoff_update(self.deployment(deployment).await, expected, previous, Some(replacement)) {
            Ok(record) => self.replace_record(record, expected, DeploymentWrite::UpdateWriterPin),
            Err(outcome) => outcome,
        }
    }
    async fn admit_replacement(&self, record: DeploymentRecord, expected: Version, limit: u64) -> ReplaceOutcome<DeploymentRecord> {
        self.replace_record(record, expected, DeploymentWrite::FillSlot(limit))
    }
    async fn register_member(&self, mut record: MemberRecord) -> Result<MemberRecord> {
        record.validate_writer_registration()?;
        let mut state = self.state()?;
        if state.members.contains_key(&record.id) { return Err(exists("Member", record.id.as_str())); }
        record.version = 1;
        state.members.insert(record.id.clone(), record.clone());
        self.persist(&mut state)?;
        Ok(record)
    }
    async fn member(&self, id: &MemberId) -> Result<Option<MemberRecord>> { Ok(self.state()?.members.get(id).cloned()) }
    async fn members(&self) -> Result<Vec<MemberRecord>> { Ok(self.state()?.members.values().cloned().collect()) }
    async fn replace_member(&self, mut record: MemberRecord, expected: Version) -> Result<Cas<MemberRecord>> {
        let mut state = self.state()?;
        let Some(current) = state.members.get(&record.id) else { return Ok(Cas::Conflict(None)); };
        if current.version != expected { return Ok(Cas::Conflict(Some(current.clone()))); }
        record.validate_replacement(current)?;
        if current.state != record.state && matches!(record.state, MemberState::Draining | MemberState::Retired)
            && state.capacity.default_demand.is_some()
            && (state.capacity.uses(&record.id) || state.held.contains_key(&record.id))
        {
            return Err(placement_capacity::contended());
        }
        record.version = expected + 1;
        state.members.insert(record.id.clone(), record.clone());
        self.persist(&mut state)?;
        Ok(Cas::Applied(record))
    }
    fn change_feed(&self) -> Option<&ChangeFeed> { Some(&self.changes) }
}

pub mod contract;

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn deployment_occupancy_serializes_admission_and_keeps_deleting_records_charged() {
        let directory = MemoryDirectory::new();
        let record = |name| DeploymentRecord::new(name, "acme", 0);
        let (left, right) = tokio::join!(
            directory.admit_deployment(record("left"), 1),
            directory.admit_deployment(record("right"), 1),
        );
        let mut installed = match (left, right) {
            (Ok(installed), Err(full)) | (Err(full), Ok(installed)) => {
                assert_eq!(full.code.as_str(), "rtdb.multi/cell-full");
                installed
            }
            outcome => panic!("unexpected admissions: {outcome:?}"),
        };
        assert_eq!(directory.deployment_occupancy().await.unwrap(), 1);
        installed.lifecycle = Lifecycle::Deleting;
        let version = installed.version;
        installed = directory.replace_deployment(installed, version).await.into_cas().unwrap().applied().unwrap();
        assert_eq!(directory.deployment_occupancy().await.unwrap(), 1);
        installed.lifecycle = Lifecycle::Deleted;
        let version = installed.version;
        directory.replace_deployment(installed, version).await.into_cas().unwrap().applied().unwrap();
        assert_eq!(directory.deployment_occupancy().await.unwrap(), 0);
        directory.admit_deployment(record("next"), 1).await.unwrap();
    }

    #[tokio::test]
    async fn regional_vacancy_releases_capacity_and_requires_fresh_bounded_reservation() {
        let directory = MemoryDirectory::new();
        let mut source = directory.admit_deployment(DeploymentRecord::new("source", "acme", 0), 1).await.unwrap();
        source.lifecycle = Lifecycle::Vacant;
        let version = source.version;
        let mut source = directory.replace_deployment(source, version).await.into_cas().unwrap().applied().unwrap();
        assert_eq!(directory.deployment_occupancy().await.unwrap(), 0);

        let mut other = directory.admit_deployment(DeploymentRecord::new("other", "acme", 0), 1).await.unwrap();
        let version = source.version;
        source.lifecycle = Lifecycle::Restoring;
        source.regional_placement = Some(RegionalPlacement { epoch: NonZeroU64::MIN, operation: uuid::Uuid::new_v4() });
        assert!(matches!(directory.replace_deployment(source.clone(), version).await, ReplaceOutcome::Refused(_)));
        assert!(matches!(directory.admit_replacement(source.clone(), version, 1).await,
            ReplaceOutcome::Refused(error) if error.code == "rtdb.multi/cell-full"));

        other.lifecycle = Lifecycle::Vacant;
        let other_version = other.version;
        directory.replace_deployment(other, other_version).await.into_cas().unwrap().applied().unwrap();
        let reserved = directory.admit_replacement(source, version, 1).await.into_cas().unwrap().applied().unwrap();
        assert_eq!(reserved.lifecycle, Lifecycle::Restoring);
        assert_eq!(directory.deployment_occupancy().await.unwrap(), 1);
    }

    #[tokio::test]
    async fn memory_replacement_admission_checks_headroom() {
        contract::replacement_admission(MemoryDirectory::new().as_ref()).await;
    }

    #[tokio::test]
    async fn memory_directory_meets_the_contract() {
        contract::run(MemoryDirectory::new().as_ref()).await;
    }

    #[test]
    fn local_directory_refuses_the_retired_snapshot_format_even_when_empty() {
        let root = std::env::temp_dir().join(format!("rtdb-directory-format-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&root).unwrap();
        std::fs::write(
            root.join("directory.json"),
            r#"{"format":1,"state":{"deployments":{},"names":{},"members":{}}}"#,
        ).unwrap();
        let rejected = MemoryDirectory::open(&root).err().expect("format 1 must be refused");
        assert_eq!(rejected.code, "rtdb.directory/state-format");
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn a_failed_local_persist_is_unknown_and_subsequent_replaces_are_refused() {
        let root = std::env::temp_dir().join(format!("rtdb-persist-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&root).unwrap();
        MemoryDirectory::initialize(&root).unwrap();
        let directory = MemoryDirectory::open(&root).unwrap();
        let created = directory.create_deployment(DeploymentRecord::new("shop", "acme", 0)).await.unwrap();
        std::fs::create_dir(root.join("directory.pending")).unwrap();

        let mut next = created.clone();
        next.epoch = 1;
        let unknown = directory.replace_deployment(next.clone(), created.version).await.unknown()
            .expect("persist failure after state mutation is unknown");
        assert_eq!(unknown.code, "rtdb.directory/state");

        let refused = directory.replace_deployment(next, created.version + 1).await.refused()
            .expect("a write blocked before mutation on an uncertain directory is refused");
        assert_eq!(refused.code, "rtdb.directory/state-uncertain");

        drop(directory);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn fleet_creation_refusal_fences_an_old_attempt_after_directory_restart() {
        let root = std::env::temp_dir().join(format!("rtdb-admission-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&root).unwrap();
        MemoryDirectory::initialize(&root).unwrap();
        let first = NonZeroU64::MIN;
        let mut requested = DeploymentRecord::new("shop", "acme", 0);
        requested.install_attempt = Some(first);
        let directory = MemoryDirectory::open(&root).unwrap();
        assert_eq!(directory.admit_fleet_deployment(requested.clone(), 0, first).await.unwrap_err().code, "rtdb.multi/cell-admission-closed");
        drop(directory);

        let directory = MemoryDirectory::open(&root).unwrap();
        assert!(directory.fleet_creation_closed("shop", first).await.unwrap());
        assert_eq!(directory.admit_fleet_deployment(requested.clone(), 1, first).await.unwrap_err().code, "rtdb.multi/cell-admission-closed");
        assert_eq!(directory.deployment_occupancy().await.unwrap(), 0);
        let next = first.checked_add(1).unwrap();
        assert_eq!(directory.admit_fleet_deployment(requested.clone(), 1, next).await.unwrap_err().code, "rtdb.directory/install-attempt");
        let mut retried = requested.clone();
        retried.install_attempt = Some(next);
        let installed = directory.admit_fleet_deployment(retried, 1, next).await.unwrap();
        assert_eq!(installed.id, requested.id);
        assert_eq!(directory.deployment_occupancy().await.unwrap(), 1);
        assert_eq!(directory.admit_fleet_deployment(requested, 0, first).await.unwrap_err().code, "rtdb.directory/exists");
        drop(directory);

        let directory = MemoryDirectory::open(&root).unwrap();
        let mut read_back = directory.deployment_by_name("shop").await.unwrap().unwrap();
        assert_eq!(read_back.install_attempt, Some(next));
        read_back.install_attempt = Some(first);
        let version = read_back.version;
        assert_eq!(directory.replace_deployment(read_back, version).await.refused().unwrap().code, "rtdb.directory/install-attempt");
        drop(directory);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_claims_on_memory_have_one_winner_per_epoch() {
        let directory: Arc<dyn Directory> = MemoryDirectory::new();
        contract::concurrent_claims(&[directory], 16, 25).await;
    }

    #[tokio::test]
    async fn atomic_owned_writer_claim_on_memory() {
        contract::atomic_owned_writer_claim(MemoryDirectory::new().as_ref()).await;
    }

    #[tokio::test]
    async fn installed_writer_handoff_pin_on_memory() {
        contract::installed_writer_handoff_pin(MemoryDirectory::new().as_ref()).await;
    }
}
