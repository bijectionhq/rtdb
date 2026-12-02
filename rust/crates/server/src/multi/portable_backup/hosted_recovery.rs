use std::{
    collections::BTreeMap,
    future::Future,
    path::{Path, PathBuf},
    sync::Arc,
};

use rtdb_s3::S3Config;
use rtdb_storage::{IoLane, IoRegion, ObjectKey};
use rtdb_types::{Anomaly, Result};
use serde::Deserialize;
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{
    HostedDatabase,
    held_objects::{Abandon, Acquirer, Attester, Verifier, read_receipt},
    staged::{BoundSource, Stage, StageAdmission},
};
use crate::{
    config::JournalFile,
    multi::root_stream,
    multi::activation::{
        ActivationAuthority, Binding, HostedReservation, operator::{HostedPublisher, attestation::Intent},
        recovery::{Operation, PlannedRecovery, Status},
        recovery_work::{HostedRecoveryCursor, RecoveryRoute, RecoveryWork, RecoveryWorkStatus},
    },
};

mod planned;

#[derive(Clone, Copy)]
pub enum PlannedStandby {
    Reserve { capacity: u64 },
    Release,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    activation_broker: PathBuf,
    #[serde(rename = "source_cell")]
    source_custody_cell: Uuid,
    #[serde(rename = "destination_cell")]
    destination_custody_cell: Uuid,
    source_journal: PathBuf,
    source_key_vault: PathBuf,
    source_objects: S3Config,
    attester_journal: PathBuf,
    attestation_signing_key: PathBuf,
    #[serde(default)]
    archives: BTreeMap<Uuid, PathBuf>,
    #[serde(default)]
    planned_move_capacity: Option<u64>,
}

pub struct HostedRecovery {
    settings: Settings,
    source: JournalFile,
    destination: JournalFile,
    attester: JournalFile,
    key_vault: PathBuf,
    objects: S3Config,
    publisher: HostedPublisher,
    checkpoints: Arc<rtdb_db::PreparedCheckpointCache>,
}

#[derive(Debug, Default)]
pub struct HostedRecoveryPass {
    pub published: usize,
    pub acknowledged: usize,
    pub deferred: bool,
}

struct RecoveryAdmission {
    transitions: Semaphore,
    installations: Semaphore,
    object_region: Arc<IoRegion>,
    object_lane: Arc<IoLane>,
}

impl RecoveryAdmission {
    fn new() -> Self {
        Self { transitions: Semaphore::new(8), installations: Semaphore::new(8),
            object_region: IoRegion::new(), object_lane: IoLane::cell() }
    }

    fn custody_region(&self, database: &str) -> Arc<IoRegion> {
        self.object_region.child_in_deployment_lane(self.object_lane.clone(), Arc::from(database))
    }
}

impl HostedRecovery {
    pub async fn read(
        path: &Path,
        destination: &JournalFile,
        key_vault: &Path,
        objects: &S3Config,
    ) -> Result<Self> {
        let settings: Settings = read_receipt(path, 64 << 10)?;
        if settings.source_custody_cell.is_nil()
            || settings.destination_custody_cell.is_nil()
            || [
                &settings.activation_broker,
                &settings.source_journal,
                &settings.source_key_vault,
                &settings.attester_journal,
                &settings.attestation_signing_key,
            ]
            .into_iter()
            .any(|path| !path.is_absolute())
            || !key_vault.is_absolute() || settings.planned_move_capacity == Some(0)
            || settings.archives.iter().any(|(operation, archive)| {
                operation.is_nil() || !archive.is_absolute()
            })
        {
            return Err(configuration());
        }
        let source = JournalFile::read(&settings.source_journal)?;
        let attester = JournalFile::read(&settings.attester_journal)?;
        if attester.anchor != destination.anchor {
            return Err(configuration());
        }
        let inventory = objects.versioned_inventory(&ObjectKey::new("multi")?, &BTreeMap::new()).await?;
        let publisher = HostedPublisher::read(
            &settings.activation_broker, settings.destination_custody_cell, destination, inventory.namespace(),
        )?;
        Ok(Self {
            settings,
            source,
            destination: destination.clone(),
            attester,
            key_vault: key_vault.into(),
            objects: objects.clone(),
            publisher,
            checkpoints: Arc::default(),
        })
    }

    pub fn require_authority(&self, authority: &ActivationAuthority) -> Result<()> {
        self.publisher.require_authority(authority)
    }

    fn route(&self) -> RecoveryRoute {
        RecoveryRoute { source_custody_cell: self.settings.source_custody_cell, destination_custody_cell: self.settings.destination_custody_cell }
    }

    pub async fn warm_batch<Ready, Warm>(
        &self, authority: &ActivationAuthority, cursor: &mut HostedRecoveryCursor,
        ready: impl Fn(String, Operation) -> Ready + Send + Sync,
        warm_member: impl Fn(String, Operation, rtdb_db::PreparedCheckpointOffer) -> Warm + Send + Sync,
    ) -> Result<()>
    where
        Ready: Future<Output = Result<bool>> + Send,
        Warm: Future<Output = Result<bool>> + Send,
    {
        self.require_authority(authority)?;
        self.checkpoints.expire();
        let route = self.route();
        for item in authority.hosted_recovery_warm_work(route, cursor).await? {
            let operation = item.operation();
            let name = item.database;
            let attempted = async {
                if ready(name.clone(), operation).await?
                    && let Some(offer) = self.stage(&name, operation).prewarm(authority, &self.checkpoints).await?
                    && warm_member(name, operation, offer).await?
                {
                    tracing::info!(target: "rtdb::recovery", operation_id = %operation.operation_id, "Prepared recovery warmed");
                    return Ok(true);
                }
                Ok::<_, Anomaly>(false)
            }.await;
            match attempted {
                Ok(true) => break,
                Ok(false) => (),
                Err(error) => tracing::warn!(target: "rtdb::recovery", operation_id = %operation.operation_id,
                    code = %error.code, "Prepared recovery warm deferred"),
            }
        }
        Ok(())
    }

    pub async fn run<Placement, Rearm, Standby>(
        &self,
        authority: &ActivationAuthority,
        cancellation: &CancellationToken,
        can_install: impl Fn(String, Operation) -> Placement + Send + Sync,
        rearm_checkpoint: impl Fn(String, Binding) -> Rearm + Send + Sync,
        standby: impl Fn(String, Operation, HostedReservation, PlannedStandby) -> Standby + Send + Sync,
    ) -> Result<()>
    where
        Placement: Future<Output = Result<bool>> + Send,
        Rearm: Future<Output = Result<()>> + Send,
        Standby: Future<Output = Result<()>> + Send,
    {
        self.require_authority(authority)?;
        let route = self.route();
        let can_install = &can_install;
        let rearm_checkpoint = &rearm_checkpoint;
        let standby = &standby;
        let admission = RecoveryAdmission::new();
        let admission = &admission;
        authority.run_recovery_queue(route, cancellation, |work| async move {
            Box::pin(self.advance_work(authority, route, work, can_install, rearm_checkpoint, standby, admission, false)).await;
        }).await;
        admission.object_region.close_and_wait().await;
        Ok(())
    }

    pub async fn advance_batch<Placement, Rearm>(
        &self,
        authority: &ActivationAuthority,
        cursor: &mut HostedRecoveryCursor,
        can_install: impl Fn(String, Operation) -> Placement + Send + Sync,
        rearm_checkpoint: impl Fn(String, Binding) -> Rearm + Send + Sync,
    ) -> Result<HostedRecoveryPass>
    where
        Placement: Future<Output = Result<bool>> + Send,
        Rearm: Future<Output = Result<()>> + Send,
    {
        self.require_authority(authority)?;
        let route = self.route();
        let admission = RecoveryAdmission::new();
        let mut pass = HostedRecoveryPass::default();
        for item in authority.hosted_recovery_work(route, cursor).await? {
            let work = self.advance_work(authority, route, item.work, &can_install, &rearm_checkpoint,
                &|_, _, _, _| async { Err(configuration()) }, &admission, true).await;
            pass.published += work.published;
            pass.acknowledged += work.acknowledged;
            pass.deferred |= work.deferred;
        }
        Ok(pass)
    }

    async fn advance_work<Placement, Rearm, Standby>(
        &self, authority: &ActivationAuthority, route: RecoveryRoute, work: RecoveryWork,
        can_install: &(impl Fn(String, Operation) -> Placement + Sync),
        rearm_checkpoint: &(impl Fn(String, Binding) -> Rearm + Sync),
        standby: &(impl Fn(String, Operation, HostedReservation, PlannedStandby) -> Standby + Sync),
        admission: &RecoveryAdmission,
        wait_for_exclusion: bool,
    ) -> HostedRecoveryPass
    where
        Placement: Future<Output = Result<bool>> + Send,
        Rearm: Future<Output = Result<()>> + Send,
        Standby: Future<Output = Result<()>> + Send,
    {
        self.checkpoints.expire();
        let mut pass = HostedRecoveryPass::default();
        let name = work.database.clone();
        let operation = work.operation();
        tracing::info!(target: "rtdb::recovery", operation_id = %operation.operation_id,
            "Hosted recovery work picked up");
        let attempted = async {
            if let Some(watermark) = work.delta_watermark() {
                if authority.resolve_hosted_recovery_work(route, &work).await? == RecoveryWorkStatus::Pending {
                    self.stage(&name, operation).resume_delta(authority, watermark).await?;
                }
                return Ok(());
            }
            let status = {
                let _permit = admission.transitions.acquire().await.expect("transition admission is open");
                authority.resolve_hosted_recovery_work(route, &work).await?
            };
            let binding = match status {
                RecoveryWorkStatus::Pending => {
                    if let Some((plan, reservation)) = work.planned()
                        && !self.prepare_planned(authority, &name, operation, plan, reservation, standby, admission).await?
                    { return Ok(()); }
                    {
                        let _permit = admission.transitions.acquire().await.expect("transition admission is open");
                        if !self.publisher.prepare(authority, route, &work, &self.source).await? { return Ok(()); }
                        if !can_install(name.clone(), operation).await? { return Ok(()); }
                        if let Err(error) = authority.notify_source_drain(route, &work).await {
                            tracing::warn!(target: "rtdb::recovery", operation_id = %operation.operation_id,
                                code = %error.code, "Source drain notification deferred");
                        }
                    }
                    let binding = self.advance(authority, &name, operation, admission, wait_for_exclusion).await?;
                    let Some(binding) = binding else { return Ok(()); };
                    pass.published += 1;
                    binding
                }
                RecoveryWorkStatus::Published { binding } => binding,
                RecoveryWorkStatus::Abandoned { candidate } => {
                    let (_, reservation) = work.planned().ok_or_else(configuration)?;
                    if let Some(incarnation) = candidate {
                        standby(name.clone(), operation, reservation.clone(), PlannedStandby::Release).await?;
                        let intent = Intent { authority_id: authority.identity(), database: name.clone(),
                            expected: operation.predecessor, operation_id: operation.operation_id,
                            cell: Some(route.destination_custody_cell), incarnation };
                        Abandon::retire_planned(authority, &self.publisher, intent, &self.destination, &self.objects, &self.key_vault).await?;
                    }
                    authority.remove_recovery_work(route, &work).await?;
                    tracing::info!(target: "rtdb::recovery", operation_id = %operation.operation_id, "Abandoned planned recovery settled");
                    return Ok(());
                }
                RecoveryWorkStatus::Finished => return Ok(()),
            };
            {
                let _permit = admission.transitions.acquire().await.expect("transition admission is open");
                tracing::info!(target: "rtdb::recovery", operation_id = %operation.operation_id,
                    "Hosted recovery directory update started");
                rearm_checkpoint(name.clone(), binding).await?;
            }
            self.publisher.acknowledge(authority, route, &work, binding).await?;
            pass.acknowledged += 1;
            tracing::info!(
                target: "rtdb::recovery", operation_id = %operation.operation_id,
                incarnation = %binding.incarnation, revision = binding.revision,
                "Hosted recovery work acknowledged"
            );
            Ok::<_, Anomaly>(())
        }.await;
        if let Err(error) = attempted {
            pass.deferred = true;
            tracing::warn!(
                target: "rtdb::recovery", database = name, operation_id = %operation.operation_id,
                code = %error.code, "Application recovery deferred"
            );
        }
        pass
    }

    async fn advance(
        &self, authority: &ActivationAuthority, name: &str, expected: Operation,
        admission: &RecoveryAdmission, wait_for_exclusion: bool,
    ) -> Result<Option<Binding>> {
        let Some((
            source,
            Status::Pending {
                intent,
                installation,
                source_fence_required,
                ..
            },
        )) = authority.frozen_hosted_recovery(name).await?
        else {
            return Ok(None);
        };
        let settings = &self.settings;
        if intent.operation != expected || source != settings.source_custody_cell
            || intent.destination_cell != Some(settings.destination_custody_cell)
        {
            return Ok(None);
        }
        let operation = intent.operation;
        if installation.is_none() {
            let checkpoints = self.checkpoints.fork();
            let stage = self.stage(name, operation);
            let destination = stage.destination.clone();
            let custody = admission.custody_region(name);
            let installation = StageAdmission::new(&admission.installations, Arc::clone(&custody));
            let receipt = stage.stage_with_checkpoints(authority, Some(checkpoints), Some(installation)).await?;
            let verifier = Verifier::from_stage(destination.clone(), receipt.clone())?;
            let readback = Acquirer::from_stage(verifier).acquire_in(authority, custody).await?;
            let verifier = Verifier::from_stage(
                HostedDatabase {
                    journal: self.attester.clone(),
                    ..destination
                },
                receipt,
            )?;
            let _permit = admission.installations.acquire().await.expect("installation admission is open");
            let attestation = Attester::for_readback(verifier, readback, settings.attestation_signing_key.clone())
                .attest(authority).await?;
            self.publisher.record_installation(authority, name, operation, attestation.manifest_sha256(), attestation).await?;
        }
        let _permit = admission.transitions.acquire().await.expect("transition admission is open");
        if source_fence_required {
            let journal = root_stream::connect_journal(&self.source)?;
            authority.fence_funded_unknown_tail(name, operation, &journal, source).await?;
        }
        let publication = if wait_for_exclusion {
            Some(authority.publish_recovery(name, operation).await?)
        } else {
            authority.publish_recovery_if_ready(name, operation).await?
        };
        match publication {
            Some(Status::Published { binding, .. }) => Ok(Some(binding)),
            _ => Ok(None),
        }
    }

    fn stage(&self, name: &str, operation: Operation) -> Stage {
        Stage {
            archive: self.settings.archives.get(&operation.operation_id).cloned(),
            source_key_vault: self.settings.source_key_vault.clone(),
            source: BoundSource {
                journal: self.source.clone(), cell: self.settings.source_custody_cell, objects: self.settings.source_objects.clone(),
            },
            operation,
            destination: HostedDatabase {
                name: name.to_owned(), journal: self.destination.clone(),
                key_vault: self.key_vault.clone(), objects: self.objects.clone(),
            },
        }
    }
}

fn configuration() -> Anomaly {
    Anomaly::incorrect(
        "rtdb/hosted-recovery-configuration",
        "Invalid hosted recovery provider configuration",
    )
}
