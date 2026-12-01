use std::{future::pending, num::NonZeroU64, sync::Arc, time::{Duration, Instant}};

use rtdb_db::{ActivationScope, MultiDatabase};
use rtdb_directory::{DeploymentRecord, Directory, Lifecycle, RegionalPlacement, ReplaceOutcome, StorageNamespaces};
use rtdb_server::multi::HostedMoveWork;
use rtdb_server::multi::activation::{Binding, HostedDurability, HostedParkOrder, HostedParkState, HostedPredecessorHandoff, HostedWakeOrder, HostedWakeReplacement};
use rtdb_storage::{IoClass, IoRegion};
use rtdb_stream_journal::{Epoch, Journal, Lsn, StreamId};
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use uuid::Uuid;

use super::{CellApplication, install_conflict, same_installation};
use crate::control::{self, ControlKey, RegionalSource, RegionalWriterRequest, Request, Response};

impl CellApplication {
    pub(crate) async fn authorize_regional_move(&self, work: &HostedMoveWork) -> Result<()> {
        let namespaces = self.retirement_namespaces().await?;
        let media = HostedDurability::new(self.journal.anchor(), namespaces.objects, namespaces.keys)?;
        if self.authority.hosted_move_pending(
            &work.database, work.deployment_id, &work.org, work.order, &self.journal, media,
        ).await? {
            self.authority.queue_hosted_move(work).await?;
        } else {
            let binding = self.authority.active_hosted_binding(&work.database, work.deployment_id, &work.org).await?;
            if !binding.is_some_and(|binding| binding.cell == work.order.cell &&
                binding.serving_operation == Some(work.order.operation_id) && binding.ready_writer_epoch.is_some())
            {
                return Err(install_conflict());
            }
        }
        Ok(())
    }

    pub(crate) async fn resume_regional_move(
        &self, directory: &dyn Directory, work: &HostedMoveWork, control: &ControlKey,
    ) -> Result<()> {
        let namespaces = self.retirement_namespaces().await?;
        let media = HostedDurability::new(self.journal.anchor(), namespaces.objects, namespaces.keys)?;
        if self.authority.hosted_move_pending(
            &work.database, work.deployment_id, &work.org, work.order, &self.journal, media,
        ).await? {
            self.move_regional(
                directory, &work.database, work.deployment_id, &work.org, work.order, work.capacity, control,
            ).await?;
        } else {
            self.release_losing_wake(directory, &work.database, work.deployment_id, &work.org, work.order, namespaces).await?;
        }
        self.authority.acknowledge_hosted_move(work).await
    }

    pub(crate) async fn regional_park_state(&self, name: &str, installation: Uuid, org: &str) -> Result<Option<HostedParkState>> {
        self.authority.hosted_park_state(name, installation, org).await
    }

    pub(crate) async fn regional_writer_starting(&self, request: &RegionalWriterRequest) -> Result<bool> {
        self.authority.host_writer_starting(&request.name, request.wake).await
    }

    pub(crate) async fn replace_regional_wake(
        &self, name: &str, installation: Uuid, org: &str, replacement: HostedWakeReplacement,
    ) -> Result<()> {
        let namespaces = self.retirement_namespaces().await?;
        let media = HostedDurability::new(self.journal.anchor(), namespaces.objects, namespaces.keys)?;
        self.authority.replace_hosted_wake(name, installation, org, replacement, &self.journal, media).await
    }

    pub(crate) async fn release_regional_wake(
        &self, directory: &dyn Directory, name: &str, installation: Uuid, org: &str, order: HostedWakeOrder,
    ) -> Result<()> {
        let namespaces = self.retirement_namespaces().await?;
        if self.release_losing_wake(directory, name, installation, org, order, namespaces).await? {
            Ok(())
        } else {
            Err(placement_unavailable())
        }
    }

    pub(crate) async fn park_regional(
        &self, directory: &dyn Directory, name: &str, installation: Uuid, org: &str, local_cell: Uuid, order: HostedParkOrder,
        control: &ControlKey,
    ) -> Result<u64> {
        let namespaces = self.retirement_namespaces().await?;
        let media = HostedDurability::new(self.journal.anchor(), namespaces.objects, namespaces.keys)?;
        let cut = if local_cell == order.cell {
            let release = async {
                if !matches!(self.release_source(directory, name, installation, org, order, namespaces, control).await, Ok(true)) {
                    pending::<()>().await;
                }
            };
            self.authority.park_hosted_with_source_release(name, installation, org, order, &self.journal, media, release).await?
        } else {
            self.authority.park_hosted(name, installation, org, order, &self.journal, media).await?
        };
        if local_cell == order.cell {
            let mut request = crate::admin::installation_record(installation, name, org)?;
            request.storage_namespaces = Some(namespaces);
            vacate(directory, &request, order.binding, VacatedSlot::Park(order.serving_epoch)).await?;
        }
        Ok(cut.through.0)
    }

    pub(crate) async fn regional_source_closing(&self, source: &RegionalSource, org: &str) -> Result<bool> {
        self.authority.source_grants_closing(&source.name, source.installation, org, source.park).await
    }

    async fn release_source(
        &self, directory: &dyn Directory, name: &str, installation: Uuid, org: &str, park: HostedParkOrder,
        namespaces: StorageNamespaces, key: &ControlKey,
    ) -> Result<bool> {
        let mut request = crate::admin::installation_record(installation, name, org)?;
        request.storage_namespaces = Some(namespaces);
        let scope = |record: &DeploymentRecord| record.id == request.id
            && record.org == org && record.storage_namespaces == Some(namespaces)
            && record.regional_placement.map_or(0, |placement| placement.epoch.get()) == park.serving_epoch
            && record.observes_application_checkpoint_recovery(park.binding.revision);
        let Some(record) = directory.deployment_by_name(name).await?.filter(scope) else { return Ok(false); };
        if record.serving_residences.is_none() || record.has_current_writer_handoff_pin() || record.application_retirement_requested {
            return Ok(false);
        }
        vacate(directory, &request, park.binding, VacatedSlot::Park(park.serving_epoch)).await?;
        let census = || async {
            Ok::<_, rtdb_types::Anomaly>(directory.deployment_by_name(name).await?
                .filter(|record| scope(record) && record.lifecycle == Lifecycle::Vacant)
                .and_then(|record| record.serving_residences))
        };
        let Some(residences) = census().await? else { return Ok(false); };
        self.authority.record_source_grants(name, installation, org, park, residences.iter().map(|r| r.instance).collect()).await?;
        futures::future::join_all(residences.into_iter().map(|residence| async move {
            let source = RegionalSource {
                name: name.to_owned(), installation, residence: residence.instance, park, challenge: Uuid::new_v4(),
            };
            let response = control::call(&residence.control_address, &Request::ReleaseRegionalSource { source: source.clone() },
                Duration::from_secs(2), key).await;
            if matches!(response, Ok(Response::RegionalSourceReleased { proof }) if key.0.verify_route(&source.confirmation(), &proof)) {
                tracing::debug!(database = name, instance = %residence.instance, "Serving residence released");
            }
        })).await;
        // The authenticated holder removes its registration after its ordered
        // shutdown. A lost control reply cannot erase that durable evidence.
        let Some(remaining) = census().await? else { return Ok(false); };
        self.authority.record_source_grants(name, installation, org, park, remaining.iter().map(|r| r.instance).collect()).await?;
        Ok(remaining.is_empty())
    }

    pub(crate) async fn release_recovered_placement(
        &self, directory: &dyn Directory, name: &str, installation: Uuid, org: &str, order: HostedPredecessorHandoff,
    ) -> Result<()> {
        let namespaces = self.retirement_namespaces().await?;
        let media = HostedDurability::new(self.journal.anchor(), namespaces.objects, namespaces.keys)?;
        let selected = self.authority.recovered_source_placement(
            name, installation, org, order, self.journal.anchor(), media,
        ).await?;
        let mut request = crate::admin::installation_record(installation, name, org)?;
        request.storage_namespaces = Some(namespaces);
        request.install_attempt = Some(selected.install_attempt);
        request.regional_placement = selected.wake.map(wake_slot).transpose()?;
        vacate(directory, &request, order.predecessor, VacatedSlot::Recovered).await
    }

    pub(crate) async fn wake_regional(
        &self, directory: &dyn Directory, name: &str, installation: Uuid, org: &str, order: HostedWakeOrder, capacity: u64,
        control: &ControlKey,
    ) -> Result<u64> {
        let namespaces = self.retirement_namespaces().await?;
        let media = HostedDurability::new(self.journal.anchor(), namespaces.objects, namespaces.keys)?;
        let selection = self.authority.hosted_wake_source(name, installation, org, order, &self.journal, media).await;
        let (original, cut) = match selection {
            Ok(selection) => selection,
            Err(error) => {
                self.release_losing_wake(directory, name, installation, org, order, namespaces).await?;
                return Err(error);
            }
        };
        let request = wake_record(name, installation, org, order, namespaces, original.attempt)?;
        reserve(directory, &request, capacity).await?;

        let active = self.authority.active_hosted_binding(name, installation, org).await?;
        if active.is_none() {
            let status = self.authority.status(name).await?;
            if status.binding != order.park.binding { return Err(install_conflict()); }
            let replay_started = Instant::now();
            let io = IoRegion::new();
            let verified = IoRegion::in_class(IoClass::Replay, async {
                let mut database = self.open_regional_replay(name, order, cut.stream, status.destination_cell, io.clone()).await?;
                database.verify_replay_through(cut.through).await
            }).await;
            io.close_and_wait().await;
            let journal_bytes = verified?;
            tracing::info!(database = name, operation = %order.operation_id,
                through = cut.through.0, ?journal_bytes, replay_elapsed_ms = replay_started.elapsed().as_millis() as u64,
                "Regional wake replay verified");
        }
        self.publish_wake(directory, &request, order, media, control).await
    }

    pub(crate) async fn move_regional(
        &self, directory: &dyn Directory, name: &str, installation: Uuid, org: &str, order: HostedWakeOrder, capacity: u64,
        control: &ControlKey,
    ) -> Result<u64> {
        let namespaces = self.retirement_namespaces().await?;
        let media = HostedDurability::new(self.journal.anchor(), namespaces.objects, namespaces.keys)?;
        let source = match self.authority.hosted_move_source(name, installation, org, order, &self.journal, media).await {
            Ok(source) => source,
            Err(error) => {
                self.release_losing_wake(directory, name, installation, org, order, namespaces).await?;
                return Err(error);
            }
        };
        let Some((original, application)) = source else {
            self.authority.park_hosted_for_move(name, installation, org, order, &self.journal, media).await?;
            return self.wake_regional(directory, name, installation, org, order, capacity, control).await;
        };
        let request = wake_record(name, installation, org, order, namespaces, original.attempt)?;
        reserve(directory, &request, capacity).await?;

        let io = IoRegion::new();
        let staged = IoRegion::in_class(IoClass::Replay, async {
            let stage_started = Instant::now();
            let head = self.journal.head(application.stream).await.map_err(journal_error)?;
            let proof = self.journal.cut(application.stream, head).await.map_err(journal_error)?;
            if proof.end() != head || proof.stream() != application.stream || head < application.minimum_head
                || proof.verify(self.journal.anchor()).is_err()
            {
                return Err(placement_unavailable());
            }
            let mut database = self.open_regional_replay(name, order, application.stream, application.custody_cell, io.clone()).await?;
            let staged_journal_bytes = database.verify_replay_through(head).await?;
            let stage_elapsed_ms = stage_started.elapsed().as_millis() as u64;
            let cut = self.authority.park_hosted_for_move(name, installation, org, order, &self.journal, media).await?;
            if cut.stream != application.stream || cut.through < head { return Err(placement_unavailable()); }
            let replay_started = Instant::now();
            let final_journal_bytes = database.verify_replay_through(cut.through).await?;
            tracing::info!(database = name, operation = %order.operation_id, staged_through = head.0,
                sealed_through = cut.through.0, ?staged_journal_bytes, ?final_journal_bytes, stage_elapsed_ms,
                replay_elapsed_ms = replay_started.elapsed().as_millis() as u64, "Regional move replay verified");
            Ok(())
        }).await;
        io.close_and_wait().await;
        if let Err(error) = staged {
            self.release_losing_wake(directory, name, installation, org, order, namespaces).await?;
            return Err(error);
        }
        self.publish_wake(directory, &request, order, media, control).await
    }

    async fn open_regional_replay(
        &self, name: &str, order: HostedWakeOrder, stream: StreamId, custody: Option<Uuid>, io: Arc<IoRegion>,
    ) -> Result<MultiDatabase> {
        let scope = ActivationScope::for_cell(self.authority.identity(), name, custody)?;
        let store = self.objects(Some(name), io).await?;
        self.database_for_maintenance(order.park.binding.incarnation, stream, scope, store)
    }

    async fn publish_wake(
        &self, directory: &dyn Directory, request: &DeploymentRecord, order: HostedWakeOrder, media: HostedDurability, control: &ControlKey,
    ) -> Result<u64> {
        let name = &request.name;
        let installation = request.id.parse().map_err(|_| install_conflict())?;
        let org = &request.org;
        let epoch = request.regional_placement.ok_or_else(install_conflict)?.epoch;
        let starting = match self.authority.start_hosted_wake(name, installation, org, order, &self.journal, media).await {
            Ok(starting) => starting,
            Err(error) => {
                let namespaces = request.storage_namespaces.ok_or_else(install_conflict)?;
                self.release_losing_wake(directory, name, installation, org, order, namespaces).await?;
                return Err(error);
            }
        };
        let open_started = Instant::now();
        activate(directory, request).await?;
        let open_elapsed_ms = open_started.elapsed().as_millis() as u64;
        if starting {
            let writer_epoch = match ready_writer(directory, request, order, control).await {
                Err(error) if error.code == "rtdb/handoff-fenced" => {
                    self.authority.retry_starting_wake(name, installation, org, order, &self.journal, media).await?;
                    return Err(placement_unavailable());
                }
                result => result?,
            };
            let publish_started = Instant::now();
            let published = self.authority.complete_hosted_wake(name, installation, org, order, &self.journal, media, writer_epoch).await?;
            if published != epoch.get() { return Err(install_conflict()); }
            tracing::info!(database = name, operation = %order.operation_id, serving_epoch = published,
                publish_elapsed_ms = publish_started.elapsed().as_millis() as u64, open_elapsed_ms, "Regional destination opened");
        }
        Ok(epoch.get())
    }

    async fn release_losing_wake(
        &self, directory: &dyn Directory, name: &str, installation: Uuid, org: &str,
        order: HostedWakeOrder, namespaces: StorageNamespaces,
    ) -> Result<bool> {
        let Some(attempt) = self.authority.hosted_wake_excluded(name, installation, org, order).await? else { return Ok(false); };
        let mut request = wake_record(name, installation, org, order, namespaces, attempt)?;
        request.lifecycle = Lifecycle::Vacant;
        close_wake(directory, request).await?;
        Ok(true)
    }
}

async fn ready_writer(
    directory: &dyn Directory, request: &DeploymentRecord, wake: HostedWakeOrder, key: &ControlKey,
) -> Result<Epoch> {
    let current = directory.deployment(&request.id).await?.filter(|current| same_slot(request, current))
        .ok_or_else(placement_unavailable)?;
    let now = rtdb_directory::now_ms();
    let mut members = directory.members().await?;
    members.retain(|member| member.control_address.is_some()
        && (current.may_place_on(member, now) || current.holder.as_ref() == Some(&member.id) && current.may_hold_on(member, now)));
    members.sort_by_key(|member| (current.holder.as_ref() != Some(&member.id), member.id.clone()));
    for member in members {
        let Some(address) = member.control_address else { continue; };
        let start = RegionalWriterRequest { name: request.name.clone(), wake, challenge: Uuid::new_v4() };
        let response = control::call(&address, &Request::PrepareRegionalWriter { request: start.clone() },
            Duration::from_secs(8), key).await;
        let (directory_epoch, writer_epoch, proof) = match response {
            Ok(Response::RegionalWriterReady { directory_epoch, writer_epoch, proof }) => (directory_epoch, writer_epoch, proof),
            Ok(Response::Refused { code, message }) if code == "rtdb/handoff-fenced" => {
                return Err(Anomaly::new(AnomalyCategory::Conflict, code, message));
            }
            _ => continue,
        };
        if key.0.verify_route(&start.confirmation(directory_epoch, writer_epoch), &proof) &&
            directory.deployment(&request.id).await?.is_some_and(|current| {
                same_slot(request, &current) && current.epoch == directory_epoch && current.holder.as_ref() == Some(&member.id)
            })
        {
            return Ok(Epoch(writer_epoch));
        }
    }
    Err(placement_unavailable())
}

fn wake_record(
    name: &str, installation: Uuid, org: &str, order: HostedWakeOrder, namespaces: StorageNamespaces, attempt: NonZeroU64,
) -> Result<DeploymentRecord> {
    let mut request = crate::admin::installation_record(installation, name, org)?;
    request.storage_namespaces = Some(namespaces);
    request.install_attempt = Some(attempt);
    request.regional_placement = Some(wake_slot(order)?);
    request.serving_residences = Some(Vec::new());
    request.lifecycle = Lifecycle::Restoring;
    Ok(request)
}

fn wake_slot(order: HostedWakeOrder) -> Result<RegionalPlacement> {
    let epoch = order.park.serving_epoch.checked_add(1).and_then(NonZeroU64::new).ok_or_else(install_conflict)?;
    Ok(RegionalPlacement { epoch, operation: order.operation_id })
}

fn journal_error(error: rtdb_stream_journal::JournalError) -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/application-journal", error.to_string())
}

fn same_slot(request: &DeploymentRecord, record: &DeploymentRecord) -> bool {
    same_installation(request, record) && record.regional_placement == request.regional_placement
}

async fn reserve(directory: &dyn Directory, request: &DeploymentRecord, capacity: u64) -> Result<()> {
    for _ in 0..8 {
        let Some(mut record) = directory.deployment_by_name(&request.name).await? else {
            match directory.admit_deployment(request.clone(), capacity).await {
                Ok(_) => return Ok(()),
                Err(error) => {
                    if directory.deployment_by_name(&request.name).await?.is_none() { return Err(error); }
                    continue;
                }
            }
        };
        if !same_installation(request, &record) { return Err(install_conflict()); }
        if same_slot(request, &record) && matches!(record.lifecycle, Lifecycle::Restoring | Lifecycle::Live | Lifecycle::Quarantined) {
            return Ok(());
        }
        if record.lifecycle != Lifecycle::Vacant || record.application_retirement_requested
            || record.regional_placement.is_some_and(|prior| request.regional_placement.is_none_or(|next| prior.epoch >= next.epoch))
        {
            return Err(install_conflict());
        }
        record.regional_placement = request.regional_placement;
        record.serving_residences = request.serving_residences.clone();
        record.recovery_enrollment_closed = false;
        record.lifecycle = Lifecycle::Restoring;
        match directory.admit_replacement(record.clone(), record.version, capacity).await {
            ReplaceOutcome::Applied(_) => return Ok(()),
            ReplaceOutcome::Refused(error) => return Err(error),
            ReplaceOutcome::Conflict(_) | ReplaceOutcome::Unknown(_) => (),
        }
    }
    Err(placement_unavailable())
}

async fn close_wake(directory: &dyn Directory, request: DeploymentRecord) -> Result<()> {
    let order = request.regional_placement.ok_or_else(install_conflict)?;
    for _ in 0..8 {
        let Some(mut record) = directory.deployment_by_name(&request.name).await? else {
            match directory.create_deployment(request.clone()).await {
                Ok(_) => return Ok(()),
                Err(error) if directory.deployment_by_name(&request.name).await?.is_none() => return Err(error),
                Err(_) => continue,
            }
        };
        if !same_installation(&request, &record) { return Err(install_conflict()); }
        if record.regional_placement.is_some_and(|existing| existing.epoch >= order.epoch && existing != order) {
            return Ok(());
        }
        if record.lifecycle == Lifecycle::Vacant && record.regional_placement == Some(order) { return Ok(()); }
        if record.application_retirement_requested || record.holder.is_some()
            || !(record.lifecycle == Lifecycle::Vacant
                || record.lifecycle == Lifecycle::Restoring && record.regional_placement == Some(order))
        {
            return Err(install_conflict());
        }
        record.lifecycle = Lifecycle::Vacant;
        if record.regional_placement != Some(order) {
            record.recovery_enrollment_closed = false;
        }
        record.regional_placement = Some(order);
        record.serving_residences = None;
        let expected = record.version;
        if directory.replace_deployment(record, expected).await.into_applied()?.is_some() { return Ok(()); }
    }
    Err(placement_unavailable())
}

async fn activate(directory: &dyn Directory, request: &DeploymentRecord) -> Result<()> {
    for _ in 0..8 {
        let mut record = directory.deployment_by_name(&request.name).await?.ok_or_else(placement_unavailable)?;
        if !same_slot(request, &record) { return Err(install_conflict()); }
        match record.lifecycle {
            Lifecycle::Live | Lifecycle::Quarantined => return Ok(()),
            Lifecycle::Restoring if record.holder.is_none() => record.lifecycle = Lifecycle::Live,
            _ => return Err(install_conflict()),
        }
        let expected = record.version;
        if directory.replace_deployment(record, expected).await.into_applied()?.is_some() { return Ok(()); }
    }
    Err(placement_unavailable())
}

#[derive(Clone, Copy)]
enum VacatedSlot {
    Park(u64),
    Recovered,
}

async fn vacate(directory: &dyn Directory, request: &DeploymentRecord, binding: Binding, slot: VacatedSlot) -> Result<()> {
    for _ in 0..8 {
        let Some(mut record) = directory.deployment_by_name(&request.name).await? else { return Ok(()); };
        if record.id != request.id || record.org != request.org || record.storage_namespaces != request.storage_namespaces {
            return Err(install_conflict());
        }
        if !record.observes_application_checkpoint_recovery(binding.revision) {
            return Ok(());
        }
        match slot {
            VacatedSlot::Park(epoch) if record.regional_placement.map_or(0, |placement| placement.epoch.get()) != epoch => return Ok(()),
            VacatedSlot::Recovered => {
                if !same_installation(request, &record) { return Err(install_conflict()); }
                if record.regional_placement != request.regional_placement { return Ok(()); }
            }
            VacatedSlot::Park(_) => (),
        }
        match record.lifecycle {
            Lifecycle::Vacant => return Ok(()),
            Lifecycle::Deleted if matches!(slot, VacatedSlot::Recovered) => return Ok(()),
            Lifecycle::Live | Lifecycle::Quarantined => (),
            Lifecycle::Restoring if record.regional_placement.is_some() => (),
            _ => return Err(install_conflict()),
        }
        record.lifecycle = Lifecycle::Vacant;
        record.epoch = record.epoch.checked_add(1).ok_or_else(install_conflict)?;
        record.holder = None;
        record.resident_idle = None;
        record.placement_move = None;
        if !matches!(slot, VacatedSlot::Recovered) {
            record.application_retirement_requested = false;
        }
        record.completed_application_checkpoint = None;
        let expected = record.version;
        if directory.replace_deployment(record, expected).await.into_applied()?.is_some() { return Ok(()); }
    }
    Err(placement_unavailable())
}

fn placement_unavailable() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/regional-placement", "The regional placement could not be recorded")
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_directory::{MemoryDirectory, MemberId};

    #[tokio::test]
    async fn recovered_placement_releases_only_the_exact_old_slot() {
        let directory = MemoryDirectory::new();
        let install = Uuid::new_v4();
        let binding = Binding { incarnation: Uuid::new_v4(), revision: 1 };
        let mut request = crate::admin::installation_record(install, "tenant", "org").unwrap();
        request.install_attempt = Some(NonZeroU64::MIN);
        request.storage_namespaces = Some(StorageNamespaces { objects: Uuid::new_v4(), keys: [1; 32] });
        request.regional_placement = Some(RegionalPlacement { epoch: NonZeroU64::MIN, operation: Uuid::new_v4() });
        let mut original = request.clone();
        original.holder = Some(MemberId("old".into()));
        let original = directory.admit_deployment(original, 1).await.unwrap();

        let mut wrong = request.clone();
        wrong.regional_placement.as_mut().unwrap().operation = Uuid::new_v4();
        vacate(directory.as_ref(), &wrong, binding, VacatedSlot::Recovered).await.unwrap();
        assert_eq!(directory.deployment_by_name("tenant").await.unwrap(), Some(original.clone()));
        wrong.install_attempt = NonZeroU64::new(2);
        assert!(vacate(directory.as_ref(), &wrong, binding, VacatedSlot::Recovered).await.is_err());

        vacate(directory.as_ref(), &request, binding, VacatedSlot::Recovered).await.unwrap();
        vacate(directory.as_ref(), &request, binding, VacatedSlot::Recovered).await.unwrap();
        let vacant = directory.deployment_by_name("tenant").await.unwrap().unwrap();
        assert_eq!(vacant.lifecycle, Lifecycle::Vacant);
        assert_eq!(vacant.holder, None);
        assert_eq!(vacant.epoch, original.epoch + 1);
        assert_eq!(directory.deployment_occupancy().await.unwrap(), 0);

        let mut later = vacant.clone();
        later.regional_placement = Some(RegionalPlacement { epoch: NonZeroU64::new(2).unwrap(), operation: Uuid::new_v4() });
        later.lifecycle = Lifecycle::Restoring;
        let later = directory.admit_replacement(later, vacant.version, 1).await.applied().unwrap();
        vacate(directory.as_ref(), &request, binding, VacatedSlot::Recovered).await.unwrap();
        assert_eq!(directory.deployment_by_name("tenant").await.unwrap(), Some(later));
        assert_eq!(directory.deployment_occupancy().await.unwrap(), 1);
    }
}
