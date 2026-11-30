use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{DeploymentRecord, StorageNamespaces, Version};

pub(crate) const WORK_PER_PASS: usize = 64;
const RETRY_MS: i64 = 60_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompletedApplicationCheckpoint {
    pub(crate) incarnation: u64,
    pub(crate) epoch: u64,
    pub(crate) namespaces: StorageNamespaces,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApplicationCheckpointProbe {
    pub record: DeploymentRecord,
    pub claim: Uuid,
}

impl DeploymentRecord {
    pub fn application_checkpoint_recovery_pending(&self) -> bool {
        self.application_checkpoint_recovery_revision.is_some() && self.completed_application_checkpoint.is_none()
    }

    pub fn observes_application_checkpoint_recovery(&self, activation_revision: u64) -> bool {
        self.application_checkpoint_recovery_revision.is_none_or(|revision| activation_revision >= revision)
    }

    pub fn rearm_application_checkpoint(&mut self, activation_revision: u64) -> bool {
        if self.application_checkpoint_recovery_revision.is_some_and(|revision| activation_revision <= revision) {
            return false;
        }
        self.application_checkpoint_recovery_revision = Some(activation_revision);
        self.completed_application_checkpoint = None;
        true
    }

    pub fn complete_parked_application_checkpoint(&mut self, activation_revision: u64) {
        if self.observes_application_checkpoint_recovery(activation_revision)
            && let Some(completed) = self.parked_application_checkpoint()
        {
            self.completed_application_checkpoint = Some(completed);
        }
    }

    fn parked_application_checkpoint(&self) -> Option<CompletedApplicationCheckpoint> {
        let namespaces = self.storage_namespaces?;
        (self.linearizable_reads && self.ensemble.is_empty() && self.holder.is_none() && self.writer_pool().is_some()).then_some(
            CompletedApplicationCheckpoint { incarnation: self.incarnation, epoch: self.epoch, namespaces },
        )
    }

    pub(crate) fn complete_application_checkpoint_probe(&self, expected: Version, activation_revision: u64) -> Option<Self> {
        let generation = self.parked_application_checkpoint()?;
        if self.version != expected || self.completed_application_checkpoint == Some(generation)
            || self.application_checkpoint_recovery_pending()
            || !self.observes_application_checkpoint_recovery(activation_revision)
        {
            return None;
        }
        let mut completed = self.clone();
        completed.completed_application_checkpoint = Some(generation);
        completed.version = expected.checked_add(1)?;
        Some(completed)
    }

    /// The storage scope and earliest probe time for an unfinished parked application checkpoint.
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
                let generation = record.parked_application_checkpoint()?;
                if record.completed_application_checkpoint == Some(generation) { return None; }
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
    deadlines: BTreeMap<(ApplicationWork, String), (i64, Option<Uuid>)>,
}

impl ApplicationWorkIndex {
    pub(crate) fn replace(&mut self, previous: Option<&DeploymentRecord>, record: &DeploymentRecord, now: i64) {
        for kind in ApplicationWork::ALL {
            let key = (kind, record.id.clone());
            if let Some(previous) = previous
                && let Some(namespaces) = previous.storage_namespaces
                && let Some((due, _)) = self.deadlines.remove(&key)
                && let Some(entries) = self.by_scope.get_mut(&(kind, namespaces))
            {
                entries.remove(&(due, previous.id.clone()));
                if entries.is_empty() { self.by_scope.remove(&(kind, namespaces)); }
            }
            if let Some((namespaces, due)) = kind.due(record, now) {
                self.by_scope.entry((kind, namespaces)).or_default().insert((due, record.id.clone()));
                self.deadlines.insert(key, (due, None));
            }
        }
    }

    pub(crate) fn owns_checkpoint_probe(&self, id: &str, claim: Uuid) -> bool {
        self.deadlines.get(&(ApplicationWork::Checkpoint, id.to_owned())).is_some_and(|(_, current)| *current == Some(claim))
    }

    pub(crate) fn take_due(&mut self, kind: ApplicationWork, namespaces: StorageNamespaces, now: i64) -> Vec<(String, Uuid)> {
        let Some(entries) = self.by_scope.get_mut(&(kind, namespaces)) else { return Vec::new(); };
        let due: Vec<_> = entries.iter().take_while(|(due, _)| *due <= now)
            .take(WORK_PER_PASS).cloned().collect();
        let retry = retry_at(now);
        due.into_iter().map(|(at, id)| {
            let claim = Uuid::new_v4();
            entries.remove(&(at, id.clone()));
            entries.insert((retry, id.clone()));
            self.deadlines.insert((kind, id.clone()), (retry, Some(claim)));
            (id, claim)
        }).collect()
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
        record.linearizable_reads = true;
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
        assert!(first.iter().all(|probe| probe.record.storage_namespaces == Some(namespaces) && probe.record.id != rest[0].record.id));
        assert!(directory.take_application_checkpoint_probes(namespaces, retry_at(now) - 1).await.unwrap().is_empty());
        assert_eq!(directory.take_application_checkpoint_probes(namespaces, retry_at(now)).await.unwrap().len(), WORK_PER_PASS);
    }

    #[tokio::test]
    async fn application_checkpoint_recovery_rearms_work_and_fences_late_park() {
        let directory = MemoryDirectory::new();
        let namespaces = StorageNamespaces { objects: Uuid::new_v4(), keys: [1; 32] };
        let original = directory.create_deployment(application("shop", namespaces)).await.unwrap();
        let old_probe = directory.take_application_checkpoint_probes(namespaces, now_ms()).await.unwrap().pop().unwrap();
        assert!(directory.complete_application_checkpoint_probe(&original.id, original.version, old_probe.claim, 1).await.unwrap());
        let mut record = directory.deployment(&original.id).await.unwrap().unwrap();
        assert!(record.rearm_application_checkpoint(2));
        let expected = record.version;
        let rearmed = directory.replace_deployment(record, expected).await.into_applied().unwrap().unwrap();
        let probe = directory.take_application_checkpoint_probes(namespaces, now_ms()).await.unwrap().pop().unwrap();
        assert_eq!(probe.record, rearmed);
        assert!(!directory.complete_application_checkpoint_probe(&original.id, rearmed.version, old_probe.claim, 2).await.unwrap());
        assert!(!directory.complete_application_checkpoint_probe(&original.id, rearmed.version, probe.claim, 1).await.unwrap());
        assert!(!directory.complete_application_checkpoint_probe(&original.id, rearmed.version, probe.claim, 2).await.unwrap());
        let mut completed = rearmed.clone();
        completed.complete_parked_application_checkpoint(2);
        directory.replace_deployment(completed, rearmed.version).await.into_applied().unwrap().unwrap();

        let mut record = directory.deployment(&original.id).await.unwrap().unwrap();
        assert!(!record.rearm_application_checkpoint(2));
        assert!(!record.rearm_application_checkpoint(1));
        let member = MemberId::fresh();
        record.holder = Some(member.clone());
        record.epoch += 1;
        assert!(record.rearm_application_checkpoint(3));
        let expected = record.version;
        let held = directory.replace_deployment(record, expected).await.into_applied().unwrap().unwrap();
        let mut next = park(&held, &member, held.epoch).unwrap();
        next.complete_parked_application_checkpoint(2);
        let parked = directory.replace_deployment(next, held.version).await.into_applied().unwrap().unwrap();
        let probe = directory.take_application_checkpoint_probes(namespaces, now_ms()).await.unwrap().pop().unwrap();
        assert_eq!(probe.record, parked);
        assert!(!directory.complete_application_checkpoint_probe(&original.id, parked.version, probe.claim, 3).await.unwrap());
        let mut completed = parked.clone();
        completed.complete_parked_application_checkpoint(3);
        directory.replace_deployment(completed, parked.version).await.into_applied().unwrap().unwrap();
        assert!(directory.take_application_checkpoint_probes(namespaces, i64::MAX).await.unwrap().is_empty());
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
    async fn application_checkpoint_completion_fences_expired_and_reopened_claims() {
        let root = std::env::temp_dir().join(format!("rtdb-checkpoint-completion-{}", Uuid::new_v4()));
        std::fs::create_dir(&root).unwrap();
        MemoryDirectory::initialize(&root).unwrap();
        let directory = MemoryDirectory::open(&root).unwrap();
        let namespaces = StorageNamespaces { objects: Uuid::new_v4(), keys: [1; 32] };
        let original = directory.create_deployment(application("shop", namespaces)).await.unwrap();
        let now = now_ms();
        let original_probe = directory.take_application_checkpoint_probes(namespaces, now).await.unwrap().pop().unwrap();
        assert!(directory.take_application_checkpoint_probes(namespaces, retry_at(now) - 1).await.unwrap().is_empty());
        let renewed = directory.take_application_checkpoint_probes(namespaces, retry_at(now)).await.unwrap().pop().unwrap();
        assert_ne!(original_probe.claim, renewed.claim);
        assert!(!directory.complete_application_checkpoint_probe(&original.id, original.version, original_probe.claim, 1).await.unwrap());
        drop(directory);

        let directory = MemoryDirectory::open(&root).unwrap();
        let current = directory.take_application_checkpoint_probes(namespaces, now_ms()).await.unwrap().pop().unwrap();
        assert!(!directory.complete_application_checkpoint_probe(&original.id, original.version, renewed.claim, 1).await.unwrap());
        assert!(directory.complete_application_checkpoint_probe(&original.id, original.version, current.claim, 1).await.unwrap());
        drop(directory);

        let directory = MemoryDirectory::open(&root).unwrap();
        assert!(directory.take_application_checkpoint_probes(namespaces, i64::MAX).await.unwrap().is_empty());
        let mut completed = directory.deployment(&original.id).await.unwrap().unwrap();
        assert!(completed.completed_application_checkpoint.is_some());
        completed.activation_crashes += 1;
        let version = completed.version;
        let mut revised = directory.replace_deployment(completed, version).await.into_applied().unwrap().unwrap();
        assert!(directory.take_application_checkpoint_probes(namespaces, i64::MAX).await.unwrap().is_empty());

        let member = MemberId::fresh();
        revised.holder = Some(member.clone());
        revised.epoch += 1;
        let version = revised.version;
        let held = directory.replace_deployment(revised, version).await.into_applied().unwrap().unwrap();
        let parked = park(&held, &member, held.epoch).unwrap();
        let parked = directory.replace_deployment(parked, held.version).await.into_applied().unwrap().unwrap();
        let Some(probe) = directory.take_application_checkpoint_probes(namespaces, now_ms()).await.unwrap().pop() else { panic!("new park is due"); };
        assert_eq!(probe.record, parked);
        assert!(!directory.complete_application_checkpoint_probe(&original.id, original.version, current.claim, 1).await.unwrap());
        assert!(directory.complete_application_checkpoint_probe(&original.id, parked.version, probe.claim, 1).await.unwrap());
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
        assert_eq!(directory.take_application_checkpoint_probes(namespaces, now_ms()).await.unwrap()[0].record, parked);
        drop(directory);

        let directory = MemoryDirectory::open(&root).unwrap();
        assert_eq!(directory.take_application_checkpoint_probes(namespaces, now_ms()).await.unwrap()[0].record, parked);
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
        assert_eq!(directory.take_application_checkpoint_probes(namespaces, expires_at_ms).await.unwrap()[0].record, recreated);
        drop(directory);
        std::fs::remove_dir_all(root).unwrap();
    }
}
