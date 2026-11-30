use rtdb_directory::{CellMovePrestage, CellMovePrestagePhase, CellTransferIntent, DeploymentRecord, Lifecycle, StorageNamespaces, now_ms};
use rtdb_storage::IoRegion;
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use uuid::Uuid;

use super::{CellHandle, await_storage_drain, cell_media, require_storage_drained, update_installation, withdraw_unreferenced_publication_origin};
use crate::deployment::{CellStorage, storage_namespaces};

pub(super) fn cancelled(record: &DeploymentRecord) -> bool {
    record.lifecycle == Lifecycle::Deleted && record.cell_transfer.is_none()
        && record.move_from.is_none() && record.storage_regions.is_empty()
        && record.cell_move_prestage.as_ref().is_some_and(|plan| {
            plan.phase == CellMovePrestagePhase::Cancelled && record.storage_generation == Some(plan.generation)
        })
}

pub(super) fn cancellation_pending(name: &str) -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, "rtdb.multi/cell-prestage-cancelling", format!("Cancellation of the pre-stage for {name} is pending"))
}

pub(super) async fn cancel(
    from: &CellHandle<'_>, to: &CellHandle<'_>, name: &str, generation: Uuid, managed: Option<&CellTransferIntent>,
) -> Result<()> {
    let conflict = || super::cell_move_conflict(from, to, name);
    if from.name == to.name || generation.is_nil()
        || !matches!((from.storage, to.storage), (CellStorage::Local { .. }, CellStorage::Local { .. }))
    {
        return Err(conflict());
    }
    let _source_maintenance = from.storage.try_local_maintenance()?;
    let _target_maintenance = to.storage.try_local_maintenance()?;
    let source = super::record(from.directory.as_ref(), name).await?;
    if !matches!(source.lifecycle, Lifecycle::Live | Lifecycle::Quarantined) {
        return Err(conflict());
    }
    let source_media = cell_media(from.storage, from.keys)?;
    let target_media = cell_media(to.storage, to.keys)?;
    let matches_plan = |plan: &CellMovePrestage| {
        plan.generation == generation && plan.source_incarnation == source.incarnation
            && plan.intent.authority.to_string() == source.id && plan.intent.name == source.name
            && plan.intent.source.cell == from.name && plan.intent.source.org == source.org
            && plan.intent.destination.cell == to.name
            && plan.source_media == source_media && plan.destination_media == target_media
            && managed.map_or(plan.intent.operation.is_none(), |intent| plan.intent == *intent)
    };
    let target = to.directory.deployment(&source.id).await?;
    let Some(plan) = source.cell_move_prestage.as_deref() else {
        return match target {
            Some(target) if cancelled(&target) && target.cell_move_prestage.as_deref().is_some_and(matches_plan) => Ok(()),
            _ => Err(conflict()),
        };
    };
    if !matches_plan(plan) || plan.phase == CellMovePrestagePhase::Cancelled { return Err(conflict()); }

    let bucket = to.storage.bucket(IoRegion::new()).await?;
    let namespaces = storage_namespaces(bucket.as_ref(), to.keys).await?;
    let tombstone = cancelled_record(&source, plan, namespaces).ok_or_else(&conflict)?;
    let matches_destination = |target: &DeploymentRecord| {
        target.id == tombstone.id && target.name == tombstone.name && target.org == tombstone.org
            && target.lineage == tombstone.lineage && target.incarnation == tombstone.incarnation
            && target.storage_generation == Some(generation) && target.storage_namespaces == Some(namespaces)
            && target.cell_move_prestage.as_ref().is_some_and(|candidate| {
                plan.with_phase(candidate.phase) == **candidate
            })
    };
    let reusable_tombstone = |target: &DeploymentRecord| {
        cancelled(target) && target.incarnation <= tombstone.incarnation
            && target.org == tombstone.org && target.lineage == tombstone.lineage
            && target.storage_namespaces == Some(namespaces)
    };
    if target.as_ref().is_some_and(|target| !matches_destination(target) && !reusable_tombstone(target)) {
        return Err(conflict());
    }

    let closing_plan = plan.with_phase(CellMovePrestagePhase::Cancelling);
    update_installation(from.directory.as_ref(), &source.id, |record| {
        if record.incarnation != source.incarnation || !matches!(record.lifecycle, Lifecycle::Live | Lifecycle::Quarantined)
            || record.cell_move_prestage.as_deref().is_none_or(|current| current != plan && *current != closing_plan)
        {
            return Err(conflict());
        }
        record.cell_move_prestage = Some(Box::new(closing_plan.clone()));
        Ok(())
    }).await?;

    let target = match target {
        Some(target) if matches_destination(&target) => target,
        target => {
            // A tombstone consumes the expected directory version even when admission was still in flight.
            let recorded = if let Some(previous) = target {
                to.directory.replace_deployment(tombstone.clone(), previous.version).await.into_cas()
                    .and_then(|cas| cas.applied().ok_or_else(&conflict))
            } else {
                to.directory.create_deployment(tombstone.clone()).await
            };
            match recorded {
                Ok(target) => target,
                Err(error) => to.directory.deployment(&source.id).await?.filter(&matches_destination).ok_or(error)?,
            }
        }
    };
    if !cancelled(&target) {
        let closed = update_installation(to.directory.as_ref(), &source.id, |record| {
            if !matches_destination(record) || record.lifecycle != Lifecycle::Moving || record.move_from.is_none()
                || record.holder.is_some() || record.cell_transfer.is_some() || record.transfer_replay_namespace.is_some()
            {
                return Err(conflict());
            }
            record.cell_move_prestage = Some(Box::new(closing_plan.clone()));
            Ok(())
        }).await?;
        await_storage_drain(to.directory.as_ref(), to.storage, to.keys, &closed).await?;
        let prefix = crate::reference::key(&closed.storage_prefix())?;
        let neighbors = to.directory.deployments().await?;
        crate::reference::require_disjoint_prefix(&prefix, neighbors.iter().filter(|other| other.id != closed.id))?;
        for object in bucket.list(Some(&prefix)).await? { bucket.delete(&object.key).await?; }
        if !bucket.list(Some(&prefix)).await?.is_empty() {
            return Err(super::cell_attempts::pending_disposal(name));
        }
        withdraw_unreferenced_publication_origin(to.keys, &closed, prefix.as_str()).await?;

        update_installation(to.directory.as_ref(), &source.id, |record| {
            if !matches_destination(record) || record.lifecycle != Lifecycle::Moving
                || record.cell_move_prestage.as_deref() != Some(&closing_plan)
            {
                return Err(conflict());
            }
            require_storage_drained(record)?;
            let (version, epoch) = (record.version, record.epoch);
            *record = tombstone.clone();
            record.version = version;
            record.epoch = epoch;
            Ok(())
        }).await?;
    }

    update_installation(from.directory.as_ref(), &source.id, |record| {
        if record.incarnation != source.incarnation || !matches!(record.lifecycle, Lifecycle::Live | Lifecycle::Quarantined)
            || record.cell_move_prestage.as_deref() != Some(&closing_plan)
        {
            return Err(conflict());
        }
        record.cell_move_prestage = None;
        Ok(())
    }).await?;
    Ok(())
}

fn cancelled_record(source: &DeploymentRecord, plan: &CellMovePrestage, namespaces: StorageNamespaces) -> Option<DeploymentRecord> {
    let mut record = DeploymentRecord::new(&source.name, &plan.intent.destination.org, vec![], now_ms());
    record.id.clone_from(&source.id);
    record.lineage.clone_from(&source.lineage);
    record.incarnation = source.incarnation.checked_add(1)?;
    record.epoch = source.epoch;
    record.storage_generation = Some(plan.generation);
    record.storage_namespaces = Some(namespaces);
    record.cell_move_prestage = Some(Box::new(plan.with_phase(CellMovePrestagePhase::Cancelled)));
    record.lifecycle = Lifecycle::Deleted;
    Some(record)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rtdb_directory::{CellResidence, Directory, MemoryDirectory};
    use crate::cells::{CellMap, MemoryCellMap};
    use crate::keys::LocalKeyService;

    use super::*;

    #[tokio::test]
    async fn cancellation_fences_a_late_prestage_admission() {
        let volume = tempfile::tempdir().unwrap();
        let source_storage = CellStorage::Local { root: volume.path().join("east") };
        let target_storage = CellStorage::Local { root: volume.path().join("west") };
        let source_keys = LocalKeyService::new(volume.path().join("east-keys")).unwrap();
        let target_keys = LocalKeyService::new(volume.path().join("west-keys")).unwrap();
        let source_directory: Arc<dyn Directory> = MemoryDirectory::new();
        let target_directory: Arc<dyn Directory> = MemoryDirectory::new();
        let from = CellHandle { name: "east", directory: &source_directory, storage: &source_storage, keys: &source_keys,
            broker: None, maximum_deployments: 1 };
        let to = CellHandle { name: "west", directory: &target_directory, storage: &target_storage, keys: &target_keys,
            broker: None, maximum_deployments: 1 };
        let map = MemoryCellMap::new();
        let mut source = DeploymentRecord::new("shop", "acme", vec![], now_ms());
        let plan = CellMovePrestage {
            phase: CellMovePrestagePhase::Open,
            intent: CellTransferIntent {
                operation: None, authority: source.id.parse().unwrap(), name: source.name.clone(),
                source: CellResidence { cell: "east".into(), org: source.org.clone() },
                destination: CellResidence { cell: "west".into(), org: source.org.clone() },
            },
            source_incarnation: source.incarnation, generation: Uuid::new_v4(),
            source_media: cell_media(from.storage, from.keys).unwrap(), destination_media: cell_media(to.storage, to.keys).unwrap(),
        };
        source.cell_move_prestage = Some(Box::new(plan.clone()));
        let source = source_directory.create_deployment(source).await.unwrap();
        assert!(map.assign("shop", "east", None).await.unwrap());
        assert!(target_directory.deployment(&source.id).await.unwrap().is_none());

        super::super::cancel_cell_move(map.as_ref(), &from, &to, "shop", plan.generation).await.unwrap();
        super::super::cancel_cell_move(map.as_ref(), &from, &to, "shop", plan.generation).await.unwrap();

        let tombstone = target_directory.deployment(&source.id).await.unwrap().unwrap();
        assert!(cancelled(&tombstone));
        let mut delayed = tombstone.clone();
        delayed.lifecycle = Lifecycle::Moving;
        delayed.cell_move_prestage = Some(Box::new(plan));
        delayed.move_from = Some(vec![]);
        assert_eq!(target_directory.admit_deployment(delayed, 1).await.unwrap_err().code, "rtdb.directory/exists");
        assert_eq!(target_directory.deployment_occupancy().await.unwrap(), 0);
        let source = source_directory.deployment(&source.id).await.unwrap().unwrap();
        assert_eq!(source.lifecycle, Lifecycle::Live);
        assert!(source.cell_move_prestage.is_none());
        assert_eq!(map.cell_of("shop").await.unwrap().as_deref(), Some("east"));
    }
}
