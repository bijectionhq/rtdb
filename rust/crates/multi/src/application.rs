mod disposal;
pub use disposal::{PoolSettlementReceipt, PoolSettlementRequest};
mod grants;
pub(crate) use grants::ResidenceRegistration;
pub(crate) use disposal::NativeDisposal;
mod maintenance;
mod placement;
mod alias_archive;
pub use alias_archive::ArchiveAliasAdmission;
mod standby;

use std::{collections::BTreeMap, net::{IpAddr, Ipv4Addr}, num::NonZeroU64, sync::Arc, time::Duration};

use rtdb_columnar::MemoryBudget;
use rtdb_crypt::FileKms;
use rtdb_db::{ActivationScope, MultiDatabase, MultiOptions, WriterAssignment};
use rtdb_directory::{DeploymentRecord, Directory, Lifecycle, MemberId, MemberRecord, StorageNamespaces, Version};
use rtdb_node::{Clock, MultiServing, SystemClock};
use rtdb_server::{
    config::{JournalFile, NodeConfiguration},
    multi::{
        activation::{ActivationAuthority, Binding, HostedActiveBinding, HostedDurability, HostedPreparation, HostedReservation, ServingApplication,
            HOSTED_WRITER_DRIFT_MICROS, HOSTED_WRITER_LEASE_MICROS},
        root_stream::connect_journal,
    },
};
use rtdb_storage::{IoClass, IoLane, IoRegion, ObjectKey, ObjectStore, disk_cache::DiskCache};
use rtdb_stream_journal::{Journal, JournalError, StreamId, StreamJournal};
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use uuid::Uuid;

use crate::deployment::CellStorage;
use rtdb_server::multi::activation::{commission_storage_namespace, read_storage_namespace};


/// The application journal, storage allocation and key provider of a cell.
pub(crate) struct CellApplication {
    journal: Arc<StreamJournal>,
    authority: Arc<ActivationAuthority>,
    kms: Arc<FileKms>,
    storage: CellStorage,
    cached: Option<(Arc<DiskCache>, ObjectKey)>,
    apple_sync: rtdb_storage::AppleSync,
    object_io: Arc<IoLane>,
    prepared_checkpoints: Arc<rtdb_db::PreparedCheckpointCache>,
    application_grants: bool,
    #[cfg(feature = "dst")]
    simulation: Option<crate::process::HostedSimulation>,
}

pub(crate) struct ApplicationResidence {
    pub(crate) driver: Arc<MultiServing>,
    pub(crate) activation_revision: u64,
    pub(crate) serving_epoch: u64,
    starting: bool,
    pub(crate) warm_binding: Option<ServingApplication>,
    io: Arc<IoRegion>,
    pub(crate) placement: HoldingPlacement,
    pub(crate) registration: Option<ResidenceRegistration>,
    pub(crate) placement_capacity: Option<crate::placement_capacity::CapacityGrant>,
}

pub(crate) struct FundingResidence {
    pub(crate) binding: Binding,
    pub(crate) serving_epoch: u64,
    pub(crate) instance: Uuid,
    pub(crate) driver: Arc<MultiServing>,
}

#[derive(Clone, Copy)]
pub(crate) struct RegionalAdmission {
    pub(crate) attempt: NonZeroU64,
    pub(crate) capacity: u64,
}

pub(crate) enum Admission {
    Installed,
    Closed,
}

impl CellApplication {
    pub(crate) async fn connect(
        binding: &JournalFile, settings: &NodeConfiguration, storage: CellStorage,
    ) -> Result<Self> {
        let kms = application_keys(settings, &storage)?;
        let authority = ActivationAuthority::for_bound_cell(binding).await?;
        let journal = connect_journal(binding)?;
        Ok(Self {
            journal, authority, kms, storage, cached: None,
            apple_sync: settings.apple_sync,
            object_io: IoLane::cell(),
            prepared_checkpoints: Arc::default(),
            application_grants: false,
            #[cfg(feature = "dst")]
            simulation: None,
        })
    }

    pub(crate) async fn connect_installer(
        binding: &JournalFile, settings: &NodeConfiguration, storage: CellStorage,
    ) -> Result<Self> {
        let kms = application_keys(settings, &storage)?;
        let authority = ActivationAuthority::for_bound_cell_operator(binding).await?;
        let journal = connect_journal(binding)?;
        Ok(Self {
            journal, authority, kms, storage, cached: None,
            apple_sync: settings.apple_sync,
            object_io: IoLane::cell(),
            prepared_checkpoints: Arc::default(),
            application_grants: false,
            #[cfg(feature = "dst")]
            simulation: None,
        })
    }

    pub(crate) async fn close_residence(&self, name: &str, residence: &ApplicationResidence) -> Result<()> {
        residence.driver.drain_residence().await?;
        if residence.driver.application_funding_closed() {
            residence.drain_provider_io().await;
            return residence.release_registration().await;
        }
        let stopped = residence.driver.shutdown_writer().await;
        residence.drain_provider_io().await;
        if let Err(error) = stopped {
            let Some(registration) = &residence.registration else { return Err(error); };
            let binding = Binding { incarnation: residence.incarnation(), revision: residence.activation_revision };
            if !registration.recovery_fenced().await
                && !self.authority.hosted_recovery_source_frozen(name, binding, residence.serving_epoch).await?
            {
                return Err(error);
            }
        }
        residence.release_registration().await
    }

    async fn serving_application(&self, name: &str) -> Result<Option<ServingApplication>> {
        self.authority.serving_application(name, self.journal.anchor()).await
    }

    pub(crate) fn with_application_grants(mut self, enabled: bool) -> Self {
        self.application_grants = enabled;
        self
    }

    pub(crate) async fn serving_funding(&self, name: &str, residence: &FundingResidence) -> Result<[u8; 32]> {
        let selected = self.serving_application(name).await?.filter(|selected| {
            selected.binding == residence.binding && selected.serving_epoch == residence.serving_epoch
                && selected.starting.is_none() && selected.handoff_fence.is_none()
        }).ok_or_else(not_held)?;
        let placement = selected.funded_placement.ok_or_else(not_held)?;
        let identity = residence.driver.ordered_writer_identity().await.ok_or_else(not_held)?;
        if ![placement.primary, placement.standby].iter().any(|candidate| candidate.proposer == identity.actor
            && candidate.principal == identity.principal && candidate.residence == residence.instance)
        {
            return Err(not_held());
        }
        placement.commitment(self.authority.identity(), name, selected.binding, selected.stream)
    }

    pub(crate) async fn confirms_funding_intent(
        &self, name: &str, residence: &FundingResidence,
        plan: rtdb_server::multi::activation::FundingPlan, commitment: [u8; 32],
    ) -> Result<bool> {
        let selected = self.serving_application(name).await?;
        let Some(selected) = selected.filter(|selected| selected.binding == residence.binding
            && selected.serving_epoch == residence.serving_epoch && selected.starting.is_none() && selected.handoff_fence.is_none())
        else { return Ok(false); };
        let roster = plan.placement.roster(self.authority.identity(), name, selected.binding, selected.stream, plan.administrator)?;
        Ok(roster.funding() == commitment)
    }

    pub(crate) async fn order_application_funding(
        &self, name: &str, residence: &FundingResidence, placement: rtdb_server::multi::activation::FundedPlacement,
        administrator: [u8; 32], directory_funding: Option<[u8; 32]>,
    ) -> Result<()> {
        let selected = self.serving_application(name).await?.filter(|selected| {
            selected.binding == residence.binding && selected.serving_epoch == residence.serving_epoch
                && selected.starting.is_none() && selected.handoff_fence.is_none()
                && selected.funded_placement.is_none_or(|previous| previous == placement)
        }).ok_or_else(not_held)?;
        let plan = rtdb_server::multi::activation::FundingPlan { placement, administrator };
        if self.authority.planned_funding(name, selected.binding).await? != Some(plan) { return Err(not_held()); }
        let roster = placement.roster(self.authority.identity(), name, selected.binding, selected.stream, administrator)?;
        if directory_funding != Some(roster.funding()) { return Err(not_held()); }
        let candidate = [placement.primary, placement.standby].into_iter().find(|candidate| candidate.residence == residence.instance)
            .ok_or_else(not_held)?;
        residence.driver.pin_commissioning_proposer(candidate.proposer).await?;
        let mut operation = [0; 16];
        operation.copy_from_slice(&roster.funding()[..16]);
        let operation = u128::from_be_bytes(operation);
        if residence.instance == placement.standby.residence {
            let assignment = DirectoryAssignment { application: selected.binding.incarnation };
            if !matches!(residence.driver.tick(&assignment).await?, rtdb_db::Role::Writer(_)) { return Err(not_held()); }
        }
        residence.driver.order_writer_roster(operation, roster).await
    }

    async fn objects(&self, deployment: Option<&str>, io: Arc<IoRegion>) -> Result<Arc<dyn ObjectStore>> {
        let io = match deployment {
            Some(name) => io.child_in_deployment_lane(self.object_io.clone(), Arc::from(name)),
            None => io.child_in_lane(self.object_io.clone()),
        };
        self.storage.open(io, self.apple_sync).await
    }

    #[cfg(feature = "dst")]
    pub(crate) fn with_simulation(mut self, simulation: Option<crate::process::HostedSimulation>) -> Self {
        self.simulation = simulation;
        self
    }

    pub(crate) fn with_disk_cache(mut self, cache: Arc<DiskCache>, namespace: Uuid) -> Result<Self> {
        if matches!(self.storage, CellStorage::S3 { .. }) {
            self.cached = Some((cache, ObjectKey::new(format!("cell/{namespace}"))?));
        }
        Ok(self)
    }

    async fn serving_objects(&self, name: &str, io: Arc<IoRegion>) -> Result<Arc<dyn ObjectStore>> {
        let store = self.objects(Some(name), Arc::clone(&io)).await?;
        #[cfg(feature = "dst")]
        let store = match &self.simulation {
            Some(simulation) => (simulation.wrap_objects)(store),
            None => store,
        };
        match &self.cached {
            Some((cache, namespace)) => Ok(cache.scope_in(namespace.clone(), store, io)?),
            None => Ok(store),
        }
    }

    pub(crate) async fn storage_namespaces(&self) -> Result<StorageNamespaces> {
        let io = IoRegion::new();
        let identity = async {
            let objects = commission_storage_namespace(self.objects(None, io.clone()).await?.as_ref()).await?;
            let vault = self.kms.enroll_recovery_vault().await?;
            Ok(namespaces(objects, vault))
        }.await;
        io.close_and_wait().await;
        identity
    }

    async fn retirement_namespaces(&self) -> Result<StorageNamespaces> {
        let io = IoRegion::new();
        let identity = async {
            let objects = read_storage_namespace(self.objects(None, io.clone()).await?.as_ref()).await?
                .ok_or_else(disposal::identity)?;
            let vault = self.kms.recovery_vault_identity().await?;
            Ok(namespaces(objects, vault))
        }.await;
        io.close_and_wait().await;
        identity
    }

    pub(crate) async fn verify_holding_completion(&self, proof: &crate::writer_retirement::completion::HoldingCompletionProof)
        -> Result<crate::writer_retirement::completion::CompletedHolding>
    {
        let completed = crate::writer_retirement::completion::verify(&self.authority, proof).await?;
        if self.journal.anchor().journal().0 != completed.release.cut.journal {
            return Err(crate::holder_handoff_evidence::conflict());
        }
        Ok(completed)
    }

    pub(crate) async fn verify_repaired_holding(&self, proof: &crate::writer_retirement::completion::HoldingRepairProof)
        -> Result<crate::writer_retirement::completion::RepairedHolding>
    {
        let repaired = crate::writer_retirement::completion::verify_repair(&self.authority, proof).await?;
        if self.journal.anchor().journal().0 != repaired.original.release.cut.journal {
            return Err(crate::holder_handoff_evidence::conflict());
        }
        Ok(repaired)
    }

    pub(crate) fn require_install_authority(&self, authority: Uuid, connection: [u8; 32], cell: Option<Uuid>) -> Result<()> {
        self.authority.require_hosted_authority(authority, connection, cell)
    }

    pub(crate) async fn active_binding(&self, name: &str, deployment: Uuid, org: &str) -> Result<Option<HostedActiveBinding>> {
        self.authority.active_hosted_binding(name, deployment, org).await
    }

    pub(crate) async fn install(
        &self, directory: &dyn Directory, name: &str, org: &str, deployment: Uuid,
        regional: Option<RegionalAdmission>,
    ) -> Result<Admission> {
        let mut request = crate::admin::installation_record(deployment, name, org)?;
        let namespaces = self.storage_namespaces().await?;
        request.storage_namespaces = Some(namespaces);
        request.install_attempt = regional.map(|regional| regional.attempt);
        request.serving_residences = regional.map(|_| Vec::new());
        let confirm = |record: DeploymentRecord| {
            if same_installation(&request, &record) && matches!(record.lifecycle, Lifecycle::Live | Lifecycle::Quarantined) {
                Ok(())
            } else {
                Err(install_conflict())
            }
        };
        if let Some(record) = directory.deployment_by_name(name).await? {
            confirm(record)?;
        } else {
            let inserted = match regional {
                Some(regional) => directory.admit_fleet_deployment(request.clone(), regional.capacity, regional.attempt).await,
                None => directory.create_deployment(request.clone()).await,
            };
            match inserted {
                Ok(record) => confirm(record)?,
                Err(error) => match directory.deployment_by_name(name).await? {
                    Some(record) => confirm(record)?,
                    None => {
                        if let Some(regional) = regional && directory.fleet_creation_closed(name, regional.attempt).await? {
                            return Ok(Admission::Closed);
                        }
                        return Err(error);
                    }
                },
            }
        }

        let durability = HostedDurability::new(self.journal.anchor(), namespaces.objects, namespaces.keys)?;
        let prepared = match regional {
            Some(regional) => self.authority.prepare_reserved_hosted_application(name, &self.journal, durability, HostedReservation {
                installation: deployment, org: org.to_owned(), attempt: regional.attempt,
            }).await?,
            None => self.authority.prepare_hosted_application(name, deployment, &self.journal, durability).await?,
        };
        let HostedPreparation::NeedsCommissioning(genesis) = prepared else {
            return Ok(Admission::Installed);
        };
        let stream = genesis.stream_id();
        let incarnation = Uuid::from_u128(stream.0);
        let binding = Binding { incarnation, revision: 1 };
        let serving = self.authority.serving_authority(name, binding)?;
        let permit = serving.acquire().await?;
        let remaining = permit.remaining()?;
        let io = IoRegion::new();
        let scope = self.authority.scope(name)?;
        let commissioned = tokio::time::timeout(remaining, async {
            let database = self.database(name, binding, 0, stream, scope, self.objects(Some(name), io.clone()).await?)?
                .with_stream_genesis(genesis)?;
            permit.check()?;
            database.create().await?;
            self.authority.commission_bound_application(name, binding, &self.journal).await?;
            permit.check()
        }).await.unwrap_or_else(|_| Err(not_held()));
        io.close_and_wait().await;
        commissioned.map(|()| Admission::Installed)
    }

    pub(crate) async fn open(&self, placement: &DeploymentRecord, memory: Arc<MemoryBudget>,
                             work_gate: Option<Arc<rtdb_node::WriterWorkGate>>,
                             demand: Option<rtdb_directory::PlacementResources>) -> Result<ApplicationResidence> {
        self.open_serving(placement, memory, work_gate, demand, false).await
    }

    pub(crate) async fn open_warm(&self, placement: &DeploymentRecord, memory: Arc<MemoryBudget>,
                                  demand: rtdb_directory::PlacementResources) -> Result<ApplicationResidence> {
        self.open_serving(placement, memory, None, Some(demand), true).await
    }

    async fn open_serving(&self, placement: &DeploymentRecord, memory: Arc<MemoryBudget>,
                          work_gate: Option<Arc<rtdb_node::WriterWorkGate>>,
                          demand: Option<rtdb_directory::PlacementResources>, warm: bool) -> Result<ApplicationResidence> {
        let name = &placement.name;
        let selected = self.serving_application(name).await?.ok_or_else(not_held)?;
        if placement.regional_placement.map_or(0, |placement| placement.epoch.get()) != selected.serving_epoch {
            return Err(not_held());
        }
        if warm && (selected.starting.is_some() || selected.handoff_fence.is_some()) { return Err(not_held()); }
        let namespaces = placement.storage_namespaces.ok_or_else(not_held)?;
        selected.require_commissioned_namespaces(namespaces.objects, namespaces.keys)?;
        let scope = ActivationScope::for_cell(self.authority.identity(), name, selected.custody_cell)?;
        let stream = selected.stream;
        let journal_unavailable = |error: JournalError| {
            Anomaly::new(AnomalyCategory::Unavailable, rtdb_node::NOT_HELD, error.to_string())
        };
        let managed = self.application_grants || self.journal.verified_writer_grant(stream).await.map_err(journal_unavailable)?.is_some();
        // The directory's legacy wake and handoff tickets still name a seal.
        if managed && (selected.starting.is_some() || selected.handoff_fence.is_some()) {
            return Err(not_held());
        }
        let cold_writer = !warm && selected.starting.is_none() && selected.handoff_fence.is_none();
        let head = match self.journal.head(stream).await {
            Ok(head) => head,
            Err(JournalError::Unavailable) if managed => self.journal.historical_published_cut(stream).await
                .map(|cut| cut.prefix.head).map_err(journal_unavailable)?,
            Err(JournalError::Unavailable) if cold_writer => self.journal.published_prefix(stream).await
                .map(|prefix| prefix.head).map_err(journal_unavailable)?,
            Err(error) => return Err(journal_unavailable(error)),
        };
        if head < selected.minimum_head { return Err(not_held()); }
        let io = IoRegion::new();
        let opened = IoRegion::in_class(IoClass::Replay, async {
            let mut database = self.database(
                name, selected.binding, selected.serving_epoch, stream, scope, self.serving_objects(name, io.clone()).await?,
            )?.with_prepared_checkpoints(Some(self.prepared_checkpoints.clone()));
            if selected.portable_pages {
                let history = self.authority.history_id(name, selected.binding).await?;
                database = database.with_portable_pages(history, rtdb_crypt::tokens::PORTABLE_PAGE_LIFETIME)?;
            }
            if managed {
                let residence = self.journal.new_proposer().map_err(journal_unavailable)?;
                database = database.with_history_journal(Arc::new(residence)).with_ordered_writer_grants();
            }
            if let Some(fence) = selected.handoff_fence {
                database = database.with_handoff_fence(fence, selected.starting.is_some());
            }
            if let Some(wake) = selected.starting {
                database = database.with_serving_authority(
                    self.authority.writer_startup_authority(name, selected.binding, selected.serving_epoch, wake.operation_id)?,
                );
            }
            if let Some(demand) = demand {
                database = database.with_residence_journal_limit(demand.replay_bytes).await?;
            }
            database.check_activation_scope(head).await?;
            let driver = MultiServing::new(database, memory).with_writer_work_gate(work_gate).with_residence_gate();
            let driver = match demand {
                Some(demand) => driver.with_placement_cpu_limit(demand.cpu_millis_per_second)?,
                None => driver,
            };
            let driver = if let Some(wake) = selected.starting {
                let public = self.authority.wake_serving_authority(name, selected.binding, selected.serving_epoch, wake.operation_id)?;
                driver.with_public_serving_authority(public)
            } else {
                driver
            };
            Ok(Arc::new(driver))
        }).await;
        match opened {
            Ok(driver) => Ok(ApplicationResidence {
                driver, activation_revision: selected.binding.revision, serving_epoch: selected.serving_epoch,
                starting: selected.starting.is_some(),
                warm_binding: warm.then_some(selected),
                io, placement: HoldingPlacement::new(placement), registration: None, placement_capacity: None,
            }),
            Err(error) => { io.close_and_wait().await; Err(error) }
        }
    }

    pub(crate) async fn confirm_warm(&self, record: &DeploymentRecord, residence: &ApplicationResidence) -> Result<()> {
        let instance = residence.registration.as_ref().ok_or_else(not_held)?.instance();
        let opened = residence.warm_binding.ok_or_else(not_held)?;
        self.confirm_warm_binding(record, instance, opened).await
    }

    pub(crate) async fn confirm_warm_binding(&self, record: &DeploymentRecord, instance: Uuid, opened: ServingApplication) -> Result<()> {
        if record.recovery_enrollment_closed || record.serving_residences.as_ref().is_none_or(|census| {
            !census.iter().any(|entry| entry.instance == instance)
        }) {
            return Err(not_held());
        }
        let placement_epoch = record.regional_placement.map_or(0, |placement| placement.epoch.get());
        let selected = self.serving_application(&record.name).await?.filter(|selected| selected.serving_epoch == placement_epoch)
            .ok_or_else(not_held)?;
        let namespaces = record.storage_namespaces.ok_or_else(not_held)?;
        selected.require_commissioned_namespaces(namespaces.objects, namespaces.keys)?;
        if selected != opened { return Err(not_held()); }
        Ok(())
    }

    fn database(
        &self, name: &str, binding: Binding, serving_epoch: u64, stream: StreamId, scope: ActivationScope, store: Arc<dyn ObjectStore>,
    ) -> Result<MultiDatabase> {
        Ok(self.database_for_maintenance(binding.incarnation, stream, scope, store)?
            .with_serving_authority(self.authority.serving_authority_at(name, binding, serving_epoch)?))
    }

    fn database_for_maintenance(
        &self, incarnation: Uuid, stream: StreamId, scope: ActivationScope, store: Arc<dyn ObjectStore>,
    ) -> Result<MultiDatabase> {
        let journal = self.journal.clone();
        let clock: Arc<dyn Fn() -> rtdb_types::Timestamp + Send + Sync> = Arc::new(|| SystemClock.now());
        #[cfg(feature = "dst")]
        let clock = self.simulation.as_ref().map_or(clock, |simulation| simulation.journal_clock.clone());
        Ok(MultiDatabase::new(
            MultiOptions {
                database: incarnation, stream, node: local_address(), lease_micros: HOSTED_WRITER_LEASE_MICROS,
                drift_micros: HOSTED_WRITER_DRIFT_MICROS,
            },
            journal, store, self.kms.clone(), clock,
        )?.with_history_journal(self.journal.clone())
            .with_keeper_clock(self.journal.clone())
            .with_row_custody()?
            .with_activation_scope(scope)?)
    }
}

fn same_installation(request: &DeploymentRecord, observed: &DeploymentRecord) -> bool {
    observed.id == request.id && observed.name == request.name && observed.org == request.org
        && observed.slot_generation == request.slot_generation
        && observed.install_attempt == request.install_attempt
        && observed.storage_namespaces == request.storage_namespaces
}

fn install_conflict() -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, "rtdb.multi/install-conflict", "The application name belongs to another installation")
}

fn namespaces(objects: Uuid, vault: Uuid) -> StorageNamespaces {
    StorageNamespaces { objects, keys: HostedDurability::vault_namespace(vault) }
}

fn application_keys(settings: &NodeConfiguration, storage: &CellStorage) -> Result<Arc<FileKms>> {
    if let CellStorage::Replicated { config } = storage {
        return Ok(Arc::new(config.vault(|| SystemClock.now().0)?));
    }
    let key_vault = settings.key_vaults.v1_checkpoint.as_ref()
        .filter(|path| path.is_absolute()).ok_or_else(|| Anomaly::incorrect(
            "rtdb.multi/application-key-vault", "The cell application requires its original generation key vault",
        ))?;
    Ok(Arc::new(FileKms::open(key_vault, || SystemClock.now().0)?))
}

impl ApplicationResidence {
    pub(crate) fn funding_residence(&self) -> Option<FundingResidence> {
        if self.starting { return None; }
        Some(FundingResidence {
            binding: Binding { incarnation: self.incarnation(), revision: self.activation_revision },
            serving_epoch: self.serving_epoch,
            instance: self.registration.as_ref()?.instance(),
            driver: self.driver.clone(),
        })
    }

    pub(crate) async fn tick(&self, assignment: &dyn WriterAssignment) -> Result<rtdb_db::Role> {
        if self.starting {
            self.driver.tick_starting_writer(assignment).await
        } else {
            self.driver.tick(assignment).await
        }
    }

    pub(crate) fn incarnation(&self) -> Uuid {
        Uuid::from_bytes(rtdb_node::serving::ServingDriver::incarnation(self.driver.as_ref()))
    }

    pub(crate) async fn drain_provider_io(&self) { self.io.close_and_wait().await; }

    pub(crate) async fn release_registration(&self) -> Result<()> {
        if let Some(registration) = &self.registration { registration.release().await?; }
        Ok(())
    }
}

/// The physical directory holding this application residence was opened for.
pub(crate) struct HoldingPlacement {
    pub(crate) deployment: String,
    incarnation: u64,
    epoch: u64,
    version: Version,
}

impl HoldingPlacement {
    pub(crate) fn epoch(&self) -> u64 { self.epoch }
    pub(crate) fn version(&self) -> Version { self.version }

    pub(crate) fn new(record: &DeploymentRecord) -> Self {
        Self {
            deployment: record.id.clone(),
            incarnation: record.slot_generation,
            epoch: record.epoch,
            version: record.version,
        }
    }

    fn same_holding(&self, record: &DeploymentRecord) -> bool {
        record.id == self.deployment && record.slot_generation == self.incarnation && record.epoch == self.epoch
    }

    pub(crate) fn confirms_claim(&self, observed: &DeploymentRecord, member: &MemberId, namespaces: StorageNamespaces) -> bool {
        self.same_holding(observed) && observed.version > self.version
            && observed.holder.as_ref() == Some(member) && !observed.is_resident_idle()
            && observed.writer_pool().is_some()
            && observed.storage_namespaces == Some(namespaces)
    }

    pub(crate) fn assignment(
        &self, application: Uuid, observed: Option<&DeploymentRecord>, member: &MemberRecord, now: i64,
    ) -> Option<DirectoryAssignment> {
        let record = observed.filter(|record| !record.is_resident_idle())?;
        self.assignment_for_record(application, record, member, now)
    }

    pub(crate) fn permits_unobserved_renewal(&self, observed: Option<&DeploymentRecord>, member: &MemberRecord, now: i64) -> bool {
        member.may_hold(now) && observed.filter(|record| record.version >= self.version)
            .is_none_or(|record| self.assigned_to(record, member, now) && !record.is_resident_idle())
    }

    pub(crate) fn assignment_for_detached_handoff(
        &self, application: Uuid, record: &DeploymentRecord, member: &MemberRecord,
        holding: &crate::holder_handoff_evidence::HoldingMove, closing: &crate::writer_quiescence::OwnedWriterClose, now: i64,
    ) -> Option<DirectoryAssignment> {
        if !holding.authorizes_park(record) || !closing.matches(member, now)
            || holding.operation != closing.operation || holding.target != closing.successor
        {
            return None;
        }
        self.assignment_for_record(application, record, member, now)
    }

    fn assignment_for_record(&self, application: Uuid, record: &DeploymentRecord, member: &MemberRecord, now: i64) -> Option<DirectoryAssignment> {
        self.assigned_to(record, member, now).then_some(DirectoryAssignment { application })
    }

    fn assigned_to(&self, record: &DeploymentRecord, member: &MemberRecord, now: i64) -> bool {
        self.same_holding(record)
            && record.version >= self.version
            && record.holder.as_ref() == Some(&member.id)
            && record.may_hold_on(member, now)
            && record.storage_namespaces.is_none_or(|namespaces| member.storage_namespaces == Some(namespaces))
    }
}

/// The directory selects the process, and the application journal grants its writer epoch.
pub(crate) struct DirectoryAssignment {
    application: Uuid,
}

impl WriterAssignment for DirectoryAssignment {
    fn preferred(&self, incarnation: Uuid) -> Option<IpAddr> {
        (self.application == incarnation).then(local_address)
    }
}

fn local_address() -> IpAddr {
    IpAddr::V4(Ipv4Addr::LOCALHOST)
}

pub(crate) fn not_held() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, rtdb_node::NOT_HELD, "The cell does not hold this application residence")
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_directory::{MemberPool, MemberRole, MemberState};

    #[tokio::test]
    async fn reading_retirement_vault_identity_does_not_enroll_an_empty_vault() {
        let files = tempfile::tempdir().unwrap();
        let path = files.path().join("keys");
        FileKms::create_directory(&path).unwrap();
        let kms = FileKms::open(&path, || SystemClock.now().0).unwrap();
        assert!(kms.recovery_vault_identity().await.is_err());
        assert!(!path.join("recovery-vault-id").exists());
        let vault = kms.enroll_recovery_vault().await.unwrap();
        assert_eq!(kms.recovery_vault_identity().await.unwrap(), vault);
    }

    #[test]
    fn ambiguous_claim_requires_the_exact_applied_placement() {
        let namespaces = StorageNamespaces { objects: Uuid::new_v4(), keys: [7; 32] };
        let member = MemberId("worker".into());
        let mut proposed = DeploymentRecord::new("example", "organization", 0);
        proposed.holder = Some(member.clone());
        proposed.epoch = 4;
        proposed.version = 8;
        proposed.storage_namespaces = Some(namespaces);
        let claim = HoldingPlacement::new(&proposed);
        assert!(!claim.confirms_claim(&proposed, &member, namespaces));
        let mut observed = proposed.clone();
        observed.version += 1;
        assert!(claim.confirms_claim(&observed, &member, namespaces));
        observed.slot_generation += 1;
        assert!(!claim.confirms_claim(&observed, &member, namespaces));
        observed.slot_generation = proposed.slot_generation;
        observed.epoch += 1;
        assert!(!claim.confirms_claim(&observed, &member, namespaces));
        observed.epoch = proposed.epoch;
        assert!(!claim.confirms_claim(&observed, &MemberId("other".into()), namespaces));
        observed.storage_namespaces = None;
        assert!(!claim.confirms_claim(&observed, &member, namespaces));
    }

    #[test]
    fn holding_assignment_requires_the_exact_live_member_and_physical_residence() {
        let now = 100;
        let member = MemberRecord {
            assigned_writer: None, id: MemberId("worker".into()),
            role: MemberRole::Node,
            address: "127.0.0.1:5432".into(),
            control_address: None,
            availability_zone: "west".into(),
            engine_version: "test".into(),
            lease_expires_at_ms: now + 10,
            state: MemberState::Eligible,
            drain_target_engine: None,
            pool: MemberPool::General,
            storage_namespaces: None,
            version: 1,
        };
        let mut record = DeploymentRecord::new("example", "organization", now);
        record.holder = Some(member.id.clone());
        record.epoch = 4;
        record.version = 8;
        let placement = HoldingPlacement::new(&record);
        let application = Uuid::new_v4();

        let assigned = placement.assignment(application, Some(&record), &member, now).unwrap();
        assert_eq!(assigned.preferred(application), Some(local_address()));
        assert_eq!(assigned.preferred(Uuid::new_v4()), None);

        let mut other = member.clone();
        other.id = MemberId("replacement".into());
        assert!(placement.assignment(application, Some(&record), &other, now).is_none());
        assert!(placement.assignment(application, None, &member, now).is_none());
        assert!(placement.assignment(application, Some(&record), &member, now + 10).is_none());

        assert!(placement.permits_unobserved_renewal(None, &member, now));
        assert!(placement.permits_unobserved_renewal(Some(&record), &member, now));
        assert!(!placement.permits_unobserved_renewal(None, &member, now + 10));

        let mut changed = record.clone();
        changed.version -= 1;
        assert!(placement.assignment(application, Some(&changed), &member, now).is_none());
        assert!(placement.permits_unobserved_renewal(Some(&changed), &member, now));
        changed.version = record.version + 1;
        assert!(placement.assignment(application, Some(&changed), &member, now).is_some());
        changed.slot_generation += 1;
        assert!(placement.assignment(application, Some(&changed), &member, now).is_none());
        changed.slot_generation = record.slot_generation;
        changed.epoch += 1;
        assert!(placement.assignment(application, Some(&changed), &member, now).is_none());
        assert!(!placement.permits_unobserved_renewal(Some(&changed), &member, now));
    }
}
