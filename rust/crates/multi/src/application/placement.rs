use std::{num::NonZeroU64, sync::Arc};

use rtdb_db::{ActivationScope, MultiDatabase};
use rtdb_directory::{DeploymentRecord, Directory, Lifecycle, RegionalPlacement, ReplaceOutcome, StorageNamespaces};
use rtdb_server::multi::activation::{Binding, HostedDurability, HostedParkOrder, HostedParkState, HostedWakeOrder};
use rtdb_storage::{IoClass, IoRegion};
use rtdb_stream_journal::{Journal, Lsn, StreamId};
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use uuid::Uuid;

use super::{CellApplication, install_conflict, same_installation};

impl CellApplication {
    pub(crate) async fn regional_park_state(&self, name: &str, installation: Uuid, org: &str) -> Result<Option<HostedParkState>> {
        self.authority.hosted_park_state(name, installation, org).await
    }

    pub(crate) async fn park_regional(
        &self, directory: &dyn Directory, name: &str, installation: Uuid, org: &str, local_cell: Uuid, order: HostedParkOrder,
    ) -> Result<u64> {
        let namespaces = self.retirement_namespaces().await?;
        let media = HostedDurability::new(self.journal.anchor(), namespaces.objects, namespaces.keys)?;
        let cut = self.authority.park_hosted(name, installation, org, order, &self.journal, media).await?;
        if local_cell == order.cell {
            let mut request = crate::admin::installation_record(installation, name, org)?;
            request.storage_namespaces = Some(namespaces);
            vacate(directory, &request, order.binding, order.serving_epoch, None).await?;
        }
        Ok(cut.through.0)
    }

    pub(crate) async fn wake_regional(
        &self, directory: &dyn Directory, name: &str, installation: Uuid, org: &str, order: HostedWakeOrder, capacity: u64,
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
            let io = IoRegion::new();
            let verified = IoRegion::in_class(IoClass::Replay, async {
                let mut database = self.open_regional_replay(name, order, cut.stream, status.destination_cell, io.clone()).await?;
                database.verify_replay_through(cut.through).await
            }).await;
            io.close_and_wait().await;
            verified?;
        }
        self.publish_wake(directory, &request, order, media).await
    }

    pub(crate) async fn move_regional(
        &self, directory: &dyn Directory, name: &str, installation: Uuid, org: &str, order: HostedWakeOrder, capacity: u64,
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
            return self.wake_regional(directory, name, installation, org, order, capacity).await;
        };
        let request = wake_record(name, installation, org, order, namespaces, original.attempt)?;
        reserve(directory, &request, capacity).await?;

        let io = IoRegion::new();
        let staged = IoRegion::in_class(IoClass::Replay, async {
            let head = self.journal.head(application.stream).await.map_err(journal_error)?;
            let proof = self.journal.cut(application.stream, head).await.map_err(journal_error)?;
            if proof.end() != head || proof.stream() != application.stream || head < application.minimum_head
                || proof.verify(self.journal.anchor()).is_err()
            {
                return Err(placement_unavailable());
            }
            let mut database = self.open_regional_replay(name, order, application.stream, application.custody_cell, io.clone()).await?;
            database.verify_replay_through(head).await?;
            let cut = self.authority.park_hosted_for_move(name, installation, org, order, &self.journal, media).await?;
            if cut.stream != application.stream || cut.through < head { return Err(placement_unavailable()); }
            database.verify_replay_through(cut.through).await?;
            tracing::info!(database = name, operation = %order.operation_id, staged_through = head.0,
                sealed_through = cut.through.0, "Regional move replay verified");
            Ok(())
        }).await;
        io.close_and_wait().await;
        if let Err(error) = staged {
            self.release_losing_wake(directory, name, installation, org, order, namespaces).await?;
            return Err(error);
        }
        self.publish_wake(directory, &request, order, media).await
    }

    async fn open_regional_replay(
        &self, name: &str, order: HostedWakeOrder, stream: StreamId, custody: Option<Uuid>, io: Arc<IoRegion>,
    ) -> Result<MultiDatabase> {
        let scope = ActivationScope::for_cell(self.authority.identity(), name, custody)?;
        let store = self.objects(io).await?;
        self.database_for_maintenance(order.park.binding.incarnation, stream, scope, store)
    }

    async fn publish_wake(
        &self, directory: &dyn Directory, request: &DeploymentRecord, order: HostedWakeOrder, media: HostedDurability,
    ) -> Result<u64> {
        let name = &request.name;
        let installation = request.id.parse().map_err(|_| install_conflict())?;
        let org = &request.org;
        let epoch = request.regional_placement.ok_or_else(install_conflict)?.epoch;
        match self.authority.wake_hosted(name, installation, org, order, &self.journal, media).await {
            Ok(published) if published == epoch.get() => {
                activate(directory, request).await?;
                Ok(published)
            }
            Ok(_) => Err(install_conflict()),
            Err(error) => {
                let namespaces = request.storage_namespaces.ok_or_else(install_conflict)?;
                self.release_losing_wake(directory, name, installation, org, order, namespaces).await?;
                Err(error)
            }
        }
    }

    async fn release_losing_wake(
        &self, directory: &dyn Directory, name: &str, installation: Uuid, org: &str,
        order: HostedWakeOrder, namespaces: StorageNamespaces,
    ) -> Result<()> {
        let epoch = order.park.serving_epoch.checked_add(1).ok_or_else(install_conflict)?;
        if self.authority.active_hosted_binding(name, installation, org).await?.is_some_and(|active| {
            active.binding == order.park.binding && active.serving_epoch >= epoch && active.cell != order.cell
        }) {
            let mut request = crate::admin::installation_record(installation, name, org)?;
            request.storage_namespaces = Some(namespaces);
            vacate(directory, &request, order.park.binding, epoch, Some(order.operation_id)).await?;
        }
        Ok(())
    }
}

fn wake_record(
    name: &str, installation: Uuid, org: &str, order: HostedWakeOrder, namespaces: StorageNamespaces, attempt: NonZeroU64,
) -> Result<DeploymentRecord> {
    let epoch = order.park.serving_epoch.checked_add(1).and_then(NonZeroU64::new).ok_or_else(install_conflict)?;
    let mut request = crate::admin::installation_record(installation, name, org)?;
    request.storage_namespaces = Some(namespaces);
    request.install_attempt = Some(attempt);
    request.regional_placement = Some(RegionalPlacement { epoch, operation: order.operation_id });
    request.lifecycle = Lifecycle::Restoring;
    Ok(request)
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
        if record.lifecycle != Lifecycle::Vacant || record.application_retirement_requested { return Err(install_conflict()); }
        record.regional_placement = request.regional_placement;
        record.lifecycle = Lifecycle::Restoring;
        match directory.admit_replacement(record.clone(), record.version, capacity).await {
            ReplaceOutcome::Applied(_) => return Ok(()),
            ReplaceOutcome::Refused(error) => return Err(error),
            ReplaceOutcome::Conflict(_) | ReplaceOutcome::Unknown(_) => (),
        }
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

async fn vacate(directory: &dyn Directory, request: &DeploymentRecord, binding: Binding, epoch: u64, operation: Option<Uuid>) -> Result<()> {
    for _ in 0..8 {
        let Some(mut record) = directory.deployment_by_name(&request.name).await? else { return Ok(()); };
        if record.id != request.id || record.org != request.org || record.storage_namespaces != request.storage_namespaces {
            return Err(install_conflict());
        }
        if !record.observes_application_checkpoint_recovery(binding.revision)
            || record.regional_placement.map_or(0, |placement| placement.epoch.get()) != epoch
        {
            return Ok(());
        }
        if operation.is_some_and(|operation| record.regional_placement.is_none_or(|placement| placement.operation != operation)) {
            return Err(install_conflict());
        }
        match record.lifecycle {
            Lifecycle::Vacant => return Ok(()),
            Lifecycle::Live | Lifecycle::Quarantined if operation.is_none() => (),
            Lifecycle::Restoring if record.regional_placement.is_some() => (),
            _ => return Err(install_conflict()),
        }
        record.lifecycle = Lifecycle::Vacant;
        record.epoch = record.epoch.checked_add(1).ok_or_else(install_conflict)?;
        record.holder = None;
        record.resident_idle = None;
        record.placement_move = None;
        record.application_retirement_requested = false;
        record.completed_application_checkpoint = None;
        let expected = record.version;
        if directory.replace_deployment(record, expected).await.into_applied()?.is_some() { return Ok(()); }
    }
    Err(placement_unavailable())
}

fn placement_unavailable() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/regional-placement", "The regional placement could not be recorded")
}
