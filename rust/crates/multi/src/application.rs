use std::{collections::BTreeMap, net::{IpAddr, Ipv4Addr}, sync::Arc};

use rtdb_columnar::MemoryBudget;
use rtdb_crypt::FileKms;
use rtdb_db::{MultiDatabase, MultiOptions, WriterAssignment};
use rtdb_directory::{DeploymentRecord, MemberRecord, StorageNamespaces, Version};
use rtdb_node::{Clock, MultiServing, SystemClock};
use rtdb_server::{
    config::{JournalFile, NodeConfiguration},
    multi::{activation::ActivationAuthority, root_stream::{BindingKey, RootStream, connect_reader_binding}},
};
use rtdb_storage::{IoRegion, ObjectKey, ObjectStore};
use rtdb_stream_journal::{Journal, StreamJournal};
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use uuid::Uuid;

use crate::deployment::{CellStorage, storage_namespace};

/// The application journal, storage allocation and key provider of a cell.
pub(crate) struct CellApplication {
    journal: Arc<StreamJournal>,
    root: Arc<RootStream>,
    authority: Arc<ActivationAuthority>,
    kms: Arc<FileKms>,
    storage: CellStorage,
    apple_sync: rtdb_storage::AppleSync,
}

pub(crate) struct ApplicationResidence {
    pub(crate) driver: Arc<MultiServing>,
    io: Arc<IoRegion>,
    pub(crate) placement: HoldingPlacement,
}

impl CellApplication {
    pub(crate) async fn connect(
        binding: &JournalFile, settings: &NodeConfiguration, storage: CellStorage,
    ) -> Result<Self> {
        let key_vault = settings.key_vaults.v1_checkpoint.as_ref()
            .filter(|path| path.is_absolute()).ok_or_else(|| Anomaly::incorrect(
                "rtdb.multi/application-key-vault", "The cell application requires its original generation key vault",
            ))?;
        let authority = ActivationAuthority::for_bound_cell(binding).await?;
        let kms = Arc::new(FileKms::open(key_vault, || SystemClock.now().0)?);
        let (journal, root) = connect_reader_binding(binding).await?;
        Ok(Self { journal, root, authority, kms, storage, apple_sync: settings.apple_sync })
    }

    async fn objects(&self, io: Arc<IoRegion>) -> Result<Arc<dyn ObjectStore>> {
        match &self.storage {
            CellStorage::Local { .. } => self.storage.bucket_with_sync(io, self.apple_sync).await,
            // Hosted Stage, verification and serving use the same application object root.
            CellStorage::S3 { config } => config.open(&ObjectKey::new("multi")?, &BTreeMap::new(), io).await,
        }
    }

    pub(crate) async fn storage_namespaces(&self) -> Result<StorageNamespaces> {
        let io = IoRegion::new();
        let identity = async {
            let objects = storage_namespace(self.objects(io.clone()).await?.as_ref()).await?;
            let keys = self.kms.enroll_recovery_vault().await?;
            Ok(StorageNamespaces { objects, keys })
        }.await;
        io.close_and_wait().await;
        identity
    }

    pub(crate) async fn open(&self, placement: &DeploymentRecord, memory: Arc<MemoryBudget>) -> Result<ApplicationResidence> {
        let name = &placement.name;
        let published = self.authority.binding(name).await?;
        let incarnation = published.incarnation;
        let key = BindingKey::Incarnation { incarnation };
        let stream = self.root.lookup(&key).await?.ok_or_else(not_held)?;
        let head = self.journal.head(stream).await.map_err(|error| {
            Anomaly::new(AnomalyCategory::Unavailable, rtdb_node::NOT_HELD, error.to_string())
        })?;
        if head.0 == 0 { return Err(not_held()); }
        let scope = self.authority.scope(name)?;
        let serving = self.authority.serving_authority(name, incarnation)?;
        let io = IoRegion::new();
        let opened = async {
            let store = self.objects(io.clone()).await?;
            let journal = Arc::new(legacy_journal::ContractAsLegacy::bound((*self.journal).clone()));
            let database = MultiDatabase::new(
                MultiOptions {
                    database: incarnation, stream, node: local_address(), lease_micros: 5_000_000, drift_micros: 250_000,
                },
                journal, store, self.kms.clone(), Arc::new(|| SystemClock.now()),
            )?.with_history_journal(self.journal.clone())
                .with_row_custody()?
                .with_activation_scope(scope)?.with_serving_authority(serving);
            database.check_activation_scope(head).await?;
            Ok(Arc::new(MultiServing::new(database, memory)))
        }.await;
        match opened {
            Ok(driver) => Ok(ApplicationResidence { driver, io, placement: HoldingPlacement::new(placement) }),
            Err(error) => { io.close_and_wait().await; Err(error) }
        }
    }
}

impl ApplicationResidence {
    pub(crate) fn incarnation(&self) -> Uuid {
        Uuid::from_bytes(rtdb_node::serving::ServingDriver::incarnation(self.driver.as_ref()))
    }

    pub(crate) async fn close(&self) -> Result<()> {
        let stopped = self.driver.shutdown_writer().await;
        self.io.close_and_wait().await;
        stopped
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
    fn new(record: &DeploymentRecord) -> Self {
        Self {
            deployment: record.id.clone(),
            incarnation: record.incarnation,
            epoch: record.epoch,
            version: record.version,
        }
    }

    pub(crate) fn assignment(
        &self, application: Uuid, observed: Option<&DeploymentRecord>, member: &MemberRecord, now: i64,
    ) -> Option<DirectoryAssignment> {
        let record = observed?;
        (record.id == self.deployment
            && record.incarnation == self.incarnation
            && record.epoch == self.epoch
            && record.version >= self.version
            && record.holder.as_ref() == Some(&member.id)
            && !record.is_resident_idle()
            && record.may_hold_on(member, now)
            && record.storage_namespaces.is_none_or(|namespaces| member.storage_namespaces == Some(namespaces)))
            .then_some(DirectoryAssignment { application })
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
    use rtdb_directory::{MemberId, MemberPool, MemberRole, MemberState};

    #[test]
    fn holding_assignment_requires_the_exact_live_member_and_physical_residence() {
        let now = 100;
        let member = MemberRecord {
            id: MemberId("worker".into()),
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
            decommission: None,
            eligibility_epoch: 0,
            version: 1,
        };
        let mut record = DeploymentRecord::new("example", "organization", Vec::new(), now);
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

        let mut changed = record.clone();
        changed.version -= 1;
        assert!(placement.assignment(application, Some(&changed), &member, now).is_none());
        changed.version = record.version + 1;
        assert!(placement.assignment(application, Some(&changed), &member, now).is_some());
        changed.incarnation += 1;
        assert!(placement.assignment(application, Some(&changed), &member, now).is_none());
        changed.incarnation = record.incarnation;
        changed.epoch += 1;
        assert!(placement.assignment(application, Some(&changed), &member, now).is_none());
    }
}
