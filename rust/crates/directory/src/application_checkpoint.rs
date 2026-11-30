use std::collections::{BTreeMap, BTreeSet};

use crate::{DeploymentRecord, Lifecycle, StorageNamespaces};

pub(crate) const PROBES_PER_PASS: usize = 64;
const RETRY_MS: i64 = 60_000;

impl DeploymentRecord {
    /// The storage scope and earliest probe for checkpoint or disposal work.
    pub fn application_checkpoint_due(&self, now: i64) -> Option<(StorageNamespaces, i64)> {
        let namespaces = self.storage_namespaces?;
        if self.holder.is_some() || !self.ensemble.is_empty() {
            return None;
        }
        if self.writer_pool().is_none() && !(self.lifecycle == Lifecycle::Deleting && self.linearizable_reads) {
            return None;
        }
        let due = self.active_move(now).map_or(now, |reservation| reservation.expires_at_ms);
        Some((namespaces, due))
    }
}

pub(crate) fn retry_at(now: i64) -> i64 { now.saturating_add(RETRY_MS) }

#[derive(Default)]
pub(crate) struct ApplicationCheckpointIndex {
    by_namespace: BTreeMap<StorageNamespaces, BTreeSet<(i64, String)>>,
    deadlines: BTreeMap<String, i64>,
}

impl ApplicationCheckpointIndex {
    pub(crate) fn replace(&mut self, previous: Option<&DeploymentRecord>, record: &DeploymentRecord, now: i64) {
        if let Some(previous) = previous
            && let Some(namespaces) = previous.storage_namespaces
            && let Some(due) = self.deadlines.remove(&previous.id)
            && let Some(entries) = self.by_namespace.get_mut(&namespaces)
        {
            entries.remove(&(due, previous.id.clone()));
            if entries.is_empty() { self.by_namespace.remove(&namespaces); }
        }
        if let Some((namespaces, due)) = record.application_checkpoint_due(now) {
            self.by_namespace.entry(namespaces).or_default().insert((due, record.id.clone()));
            self.deadlines.insert(record.id.clone(), due);
        }
    }

    pub(crate) fn take_due(&mut self, namespaces: StorageNamespaces, now: i64) -> Vec<String> {
        let Some(entries) = self.by_namespace.get_mut(&namespaces) else { return Vec::new(); };
        let due: Vec<_> = entries.iter().take_while(|(due, _)| *due <= now)
            .take(PROBES_PER_PASS).cloned().collect();
        let retry = retry_at(now);
        for (at, id) in &due {
            entries.remove(&(*at, id.clone()));
            entries.insert((retry, id.clone()));
            self.deadlines.insert(id.clone(), retry);
        }
        due.into_iter().map(|(_, id)| id).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Directory, MemberId, MemoryDirectory, PlacementMove, now_ms, park};
    use uuid::Uuid;

    fn application(name: &str, namespaces: StorageNamespaces) -> DeploymentRecord {
        let mut record = DeploymentRecord::new(name, "acme", vec![], now_ms());
        record.storage_namespaces = Some(namespaces);
        record
    }

    #[tokio::test]
    async fn application_checkpoint_probes_are_bounded_and_retry_missed_work() {
        let directory = MemoryDirectory::new();
        let namespaces = StorageNamespaces { objects: Uuid::new_v4(), keys: [1; 32] };
        let elsewhere = StorageNamespaces { keys: [2; 32], ..namespaces };
        directory.create_deployment(application("elsewhere", elsewhere)).await.unwrap();
        for index in 0..=PROBES_PER_PASS {
            directory.create_deployment(application(&format!("app-{index}"), namespaces)).await.unwrap();
        }

        let now = now_ms();
        let first = directory.take_application_checkpoint_probes(namespaces, now).await.unwrap();
        assert_eq!(first.len(), PROBES_PER_PASS);
        let rest = directory.take_application_checkpoint_probes(namespaces, now).await.unwrap();
        assert_eq!(rest.len(), 1);
        assert!(first.iter().all(|record| record.storage_namespaces == Some(namespaces) && record.id != rest[0].id));
        assert!(directory.take_application_checkpoint_probes(namespaces, retry_at(now) - 1).await.unwrap().is_empty());
        assert_eq!(directory.take_application_checkpoint_probes(namespaces, retry_at(now)).await.unwrap().len(), PROBES_PER_PASS);
    }

    #[tokio::test]
    async fn a_fenced_native_disposal_is_due_until_its_receipt_is_retained() {
        let directory = MemoryDirectory::new();
        let namespaces = StorageNamespaces { objects: Uuid::new_v4(), keys: [3; 32] };
        let mut record = application("retiring", namespaces);
        record.linearizable_reads = true;
        record.lifecycle = Lifecycle::Deleting;
        let record = directory.create_deployment(record).await.unwrap();
        assert_eq!(directory.take_application_checkpoint_probes(namespaces, now_ms()).await.unwrap(), [record.clone()]);
        let mut completed = record.clone();
        completed.lifecycle = Lifecycle::Deleted;
        directory.replace_deployment(completed, record.version).await.into_applied().unwrap().unwrap();
        assert!(directory.take_application_checkpoint_probes(namespaces, retry_at(now_ms())).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn application_checkpoint_probes_survive_parking_restart_and_reactivation() {
        let root = std::env::temp_dir().join(format!("rtdb-checkpoint-probes-{}", Uuid::new_v4()));
        std::fs::create_dir(&root).unwrap();
        MemoryDirectory::initialize(&root).unwrap();
        let directory = MemoryDirectory::open(&root).unwrap();
        let namespaces = StorageNamespaces { objects: Uuid::new_v4(), keys: [1; 32] };
        let member = MemberId::fresh();
        let mut held = application("shop", namespaces);
        held.holder = Some(member.clone());
        let held = directory.create_deployment(held).await.unwrap();
        assert!(directory.take_application_checkpoint_probes(namespaces, now_ms()).await.unwrap().is_empty());

        let parked = park(&held, &member, held.epoch).unwrap();
        let parked = directory.replace_deployment(parked, held.version).await.into_applied().unwrap().unwrap();
        assert_eq!(directory.take_application_checkpoint_probes(namespaces, now_ms()).await.unwrap(), [parked.clone()]);
        drop(directory);

        let directory = MemoryDirectory::open(&root).unwrap();
        assert_eq!(directory.take_application_checkpoint_probes(namespaces, now_ms()).await.unwrap(), [parked.clone()]);
        let mut reactivated = parked.clone();
        reactivated.holder = Some(member.clone());
        reactivated.epoch += 1;
        let reactivated = directory.replace_deployment(reactivated, parked.version).await.into_applied().unwrap().unwrap();
        assert!(directory.take_application_checkpoint_probes(namespaces, retry_at(now_ms())).await.unwrap().is_empty());

        let expires_at_ms = retry_at(now_ms());
        let mut recreated = park(&reactivated, &member, reactivated.epoch).unwrap();
        recreated.incarnation += 1;
        recreated.placement_move = Some(PlacementMove { target: member, request: Uuid::new_v4(), expires_at_ms });
        let recreated = directory.replace_deployment(recreated, reactivated.version).await.into_applied().unwrap().unwrap();
        assert!(directory.take_application_checkpoint_probes(namespaces, expires_at_ms - 1).await.unwrap().is_empty());
        assert_eq!(directory.take_application_checkpoint_probes(namespaces, expires_at_ms).await.unwrap(), [recreated]);
        drop(directory);
        std::fs::remove_dir_all(root).unwrap();
    }
}
