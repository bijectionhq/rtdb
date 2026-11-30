use std::collections::{BTreeMap, BTreeSet};

use crate::{DeploymentRecord, StorageNamespaces};

pub(crate) const WORK_PER_PASS: usize = 64;
const RETRY_MS: i64 = 60_000;

impl DeploymentRecord {
    pub fn application_checkpoint_due(&self, now: i64) -> Option<(StorageNamespaces, i64)> {
        ApplicationWork::Checkpoint.due(self, now)
    }
}

#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) enum ApplicationWork {
    Checkpoint,
    Retirement,
}

impl ApplicationWork {
    pub(crate) const ALL: [Self; 2] = [Self::Checkpoint, Self::Retirement];

    pub(crate) fn due(self, record: &DeploymentRecord, now: i64) -> Option<(StorageNamespaces, i64)> {
        let namespaces = record.storage_namespaces?;
        if !record.ensemble.is_empty() {
            return None;
        }
        match self {
            Self::Checkpoint => {
                if record.holder.is_some() || record.writer_pool().is_none() {
                    return None;
                }
                let due = record.active_move(now).map_or(now, |reservation| reservation.expires_at_ms);
                Some((namespaces, due))
            }
            Self::Retirement => {
                (record.application_retirement_requested && record.linearizable_reads && matches!(
                    record.lifecycle, crate::Lifecycle::Live | crate::Lifecycle::Quarantined | crate::Lifecycle::Deleting
                )).then_some((namespaces, now))
            }
        }
    }
}

pub(crate) fn retry_at(now: i64) -> i64 { now.saturating_add(RETRY_MS) }

#[derive(Default)]
pub(crate) struct ApplicationWorkIndex {
    by_scope: BTreeMap<(ApplicationWork, StorageNamespaces), BTreeSet<(i64, String)>>,
    deadlines: BTreeMap<(ApplicationWork, String), i64>,
}

impl ApplicationWorkIndex {
    pub(crate) fn replace(&mut self, previous: Option<&DeploymentRecord>, record: &DeploymentRecord, now: i64) {
        for kind in ApplicationWork::ALL {
            let key = (kind, record.id.clone());
            if let Some(previous) = previous
                && let Some(namespaces) = previous.storage_namespaces
                && let Some(due) = self.deadlines.remove(&key)
                && let Some(entries) = self.by_scope.get_mut(&(kind, namespaces))
            {
                entries.remove(&(due, previous.id.clone()));
                if entries.is_empty() { self.by_scope.remove(&(kind, namespaces)); }
            }
            if let Some((namespaces, due)) = kind.due(record, now) {
                self.by_scope.entry((kind, namespaces)).or_default().insert((due, record.id.clone()));
                self.deadlines.insert(key, due);
            }
        }
    }

    pub(crate) fn take_due(&mut self, kind: ApplicationWork, namespaces: StorageNamespaces, now: i64) -> Vec<String> {
        let Some(entries) = self.by_scope.get_mut(&(kind, namespaces)) else { return Vec::new(); };
        let due: Vec<_> = entries.iter().take_while(|(due, _)| *due <= now)
            .take(WORK_PER_PASS).cloned().collect();
        let retry = retry_at(now);
        for (at, id) in &due {
            entries.remove(&(*at, id.clone()));
            entries.insert((retry, id.clone()));
            self.deadlines.insert((kind, id.clone()), retry);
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
        for index in 0..=WORK_PER_PASS {
            directory.create_deployment(application(&format!("app-{index}"), namespaces)).await.unwrap();
        }

        let now = now_ms();
        let first = directory.take_application_checkpoint_probes(namespaces, now).await.unwrap();
        assert_eq!(first.len(), WORK_PER_PASS);
        let rest = directory.take_application_checkpoint_probes(namespaces, now).await.unwrap();
        assert_eq!(rest.len(), 1);
        assert!(first.iter().all(|record| record.storage_namespaces == Some(namespaces) && record.id != rest[0].id));
        assert!(directory.take_application_checkpoint_probes(namespaces, retry_at(now) - 1).await.unwrap().is_empty());
        assert_eq!(directory.take_application_checkpoint_probes(namespaces, retry_at(now)).await.unwrap().len(), WORK_PER_PASS);
    }

    #[tokio::test]
    async fn application_retirements_are_scoped_bounded_and_retried() {
        let directory = MemoryDirectory::new();
        let namespaces = StorageNamespaces { objects: Uuid::new_v4(), keys: [1; 32] };
        let elsewhere = StorageNamespaces { keys: [2; 32], ..namespaces };
        let mut other = application("elsewhere", elsewhere);
        other.linearizable_reads = true;
        other.application_retirement_requested = true;
        directory.create_deployment(other).await.unwrap();
        directory.create_deployment(application("dormant", namespaces)).await.unwrap();
        for index in 0..=WORK_PER_PASS {
            let mut record = application(&format!("app-{index}"), namespaces);
            record.linearizable_reads = true;
            record.application_retirement_requested = true;
            directory.create_deployment(record).await.unwrap();
        }

        let now = now_ms();
        let first = directory.take_application_retirements(namespaces, now).await.unwrap();
        assert_eq!(first.len(), WORK_PER_PASS);
        let rest = directory.take_application_retirements(namespaces, now).await.unwrap();
        assert_eq!(rest.len(), 1);
        assert!(first.iter().chain(&rest).all(|record| record.application_retirement_requested
            && record.storage_namespaces == Some(namespaces)));
        assert!(!first.iter().any(|record| record.id == rest[0].id));
        assert!(directory.take_application_retirements(namespaces, retry_at(now) - 1).await.unwrap().is_empty());
        assert_eq!(directory.take_application_retirements(namespaces, retry_at(now)).await.unwrap().len(), WORK_PER_PASS);
    }

    #[tokio::test]
    async fn application_retirements_survive_restart_between_registration_and_activation() {
        let root = std::env::temp_dir().join(format!("rtdb-application-retirements-{}", Uuid::new_v4()));
        std::fs::create_dir(&root).unwrap();
        MemoryDirectory::initialize(&root).unwrap();
        let directory = MemoryDirectory::open(&root).unwrap();
        let namespaces = StorageNamespaces { objects: Uuid::new_v4(), keys: [1; 32] };
        let mut original = application("shop", namespaces);
        original.linearizable_reads = true;
        let original = directory.create_deployment(original).await.unwrap();
        let mut requested = original.clone();
        requested.application_retirement_requested = true;
        let requested = directory.replace_deployment(requested, original.version).await.into_applied().unwrap().unwrap();
        assert_eq!(directory.take_application_retirements(namespaces, now_ms()).await.unwrap(), [requested.clone()]);
        drop(directory);

        let directory = MemoryDirectory::open(&root).unwrap();
        assert_eq!(directory.take_application_retirements(namespaces, now_ms()).await.unwrap(), [requested.clone()]);
        let mut disposed = requested.clone();
        disposed.lifecycle = crate::Lifecycle::Deleted;
        directory.replace_deployment(disposed, requested.version).await.into_applied().unwrap().unwrap();
        assert!(directory.take_application_retirements(namespaces, retry_at(now_ms())).await.unwrap().is_empty());
        drop(directory);
        std::fs::remove_dir_all(root).unwrap();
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
