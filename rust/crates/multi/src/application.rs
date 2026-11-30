mod maintenance;

use std::{collections::BTreeMap, net::{IpAddr, Ipv4Addr}, num::NonZeroU64, sync::Arc};

use rtdb_columnar::MemoryBudget;
use rtdb_crypt::FileKms;
use rtdb_db::{MultiDatabase, MultiOptions, WriterAssignment};
use rtdb_directory::{DeploymentRecord, Directory, Lifecycle, MemberId, MemberRecord, StorageNamespaces, Version};
use rtdb_node::{Clock, MultiServing, SystemClock};
use rtdb_server::{
    config::{JournalFile, NodeConfiguration},
    multi::{activation::{ActivationAuthority, Binding}, root_stream::{BindingKey, RootStream, connect_binding, connect_reader_binding}},
};
use rtdb_storage::{IoRegion, ObjectKey, ObjectStore};
use rtdb_stream_journal::{Journal, Lsn, StreamId, StreamJournal};
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use uuid::Uuid;

use crate::deployment::{CellStorage, existing_storage_namespace, storage_namespace};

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
        let kms = application_keys(settings)?;
        let authority = ActivationAuthority::for_bound_cell(binding).await?;
        let (journal, root) = connect_reader_binding(binding).await?;
        Ok(Self { journal, root, authority, kms, storage, apple_sync: settings.apple_sync })
    }

    pub(crate) async fn connect_installer(
        binding: &JournalFile, settings: &NodeConfiguration, storage: CellStorage,
    ) -> Result<Self> {
        let kms = application_keys(settings)?;
        let authority = ActivationAuthority::for_bound_cell_operator(binding).await?;
        let (journal, root) = connect_binding(binding).await?;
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
            let vault = self.kms.enroll_recovery_vault().await?;
            Ok(namespaces(objects, vault))
        }.await;
        io.close_and_wait().await;
        identity
    }

    async fn retirement_namespaces(&self) -> Result<StorageNamespaces> {
        let io = IoRegion::new();
        let identity = async {
            let objects = existing_storage_namespace(self.objects(io.clone()).await?.as_ref()).await?
                .ok_or_else(retirement_scope)?;
            let vault = self.kms.recovery_vault_identity().await?;
            Ok(namespaces(objects, vault))
        }.await;
        io.close_and_wait().await;
        identity
    }

    pub(crate) async fn install(
        &self, directory: &dyn Directory, name: &str, org: &str, deployment: Uuid,
    ) -> Result<()> {
        let mut request = crate::admin::installation_record(deployment, name, org)?;
        request.storage_namespaces = Some(self.storage_namespaces().await?);
        let confirm = |record: DeploymentRecord| {
            if record.id == request.id && record.org == request.org && record.lineage == request.lineage
                && record.parent.is_none() && record.incarnation == request.incarnation
                && record.ensemble.is_empty() && record.storage_namespaces == request.storage_namespaces
                && record.linearizable_reads && matches!(record.lifecycle, Lifecycle::Live | Lifecycle::Quarantined)
            {
                Ok(())
            } else {
                Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.multi/install-conflict", "The application name belongs to another installation"))
            }
        };
        if let Some(record) = directory.deployment_by_name(name).await? {
            confirm(record)?;
        } else {
            match directory.create_deployment(request.clone()).await {
                Ok(record) => confirm(record)?,
                Err(error) => match directory.deployment_by_name(name).await? {
                    Some(record) => confirm(record)?,
                    None => return Err(error),
                },
            }
        }

        let binding = self.authority.bootstrap_bound_cell(name, deployment).await?;
        let serving = self.authority.serving_authority(name, deployment)?;
        let permit = serving.acquire().await?;
        let remaining = permit.remaining()?;
        let io = IoRegion::new();
        let commissioned = tokio::time::timeout(remaining, async {
            let stream = self.root.bind(BindingKey::Incarnation { incarnation: deployment }).await?;
            let database = self.database(name, deployment, stream, self.objects(io.clone()).await?)?;
            permit.check()?;
            database.create().await?;
            self.authority.commission_bound_application(name, binding, &self.journal, &self.root).await?;
            permit.check()
        }).await.unwrap_or_else(|_| Err(not_held()));
        io.close_and_wait().await;
        commissioned
    }

    pub(crate) async fn schedule_disposal(
        &self, directory: &dyn Directory, name: &str, org: &str, installation: Uuid,
    ) -> Result<NonZeroU64> {
        let namespaces = self.retirement_namespaces().await?;
        let residence = retirement_residence(directory, name, org, installation, namespaces).await?;
        let epoch = residence.epoch.checked_add(1).and_then(NonZeroU64::new).ok_or_else(retirement_scope)?;
        let binding = Binding { incarnation: installation, revision: 1 };
        let scheduled = self.authority.schedule_retirement(name, binding, epoch).await?;
        retirement_residence(directory, name, org, installation, namespaces).await?;
        Ok(scheduled)
    }

    pub(crate) async fn inspect_disposal(
        &self, directory: &dyn Directory, name: &str, org: &str, installation: Uuid,
    ) -> Result<Option<NonZeroU64>> {
        let namespaces = self.retirement_namespaces().await?;
        retirement_residence(directory, name, org, installation, namespaces).await?;
        self.authority.scheduled_retirement(name, Binding { incarnation: installation, revision: 1 }).await
    }

    pub(crate) async fn open(&self, placement: &DeploymentRecord, memory: Arc<MemoryBudget>) -> Result<ApplicationResidence> {
        let name = &placement.name;
        let published = self.authority.status(name).await?;
        if published.grants_closed { return Err(not_held()); }
        let incarnation = published.binding.incarnation;
        let key = BindingKey::Incarnation { incarnation };
        let stream = self.root.lookup(&key).await?.ok_or_else(not_held)?;
        let head = self.journal.head(stream).await.map_err(|error| {
            Anomaly::new(AnomalyCategory::Unavailable, rtdb_node::NOT_HELD, error.to_string())
        })?;
        if head == Lsn(0) { return Err(not_held()); }
        let io = IoRegion::new();
        let opened = async {
            let database = self.database(name, incarnation, stream, self.objects(io.clone()).await?)?;
            database.check_activation_scope(head).await?;
            Ok(Arc::new(MultiServing::new(database, memory)))
        }.await;
        match opened {
            Ok(driver) => Ok(ApplicationResidence { driver, io, placement: HoldingPlacement::new(placement) }),
            Err(error) => { io.close_and_wait().await; Err(error) }
        }
    }

    fn database(
        &self, name: &str, incarnation: Uuid, stream: StreamId, store: Arc<dyn ObjectStore>,
    ) -> Result<MultiDatabase> {
        let scope = self.authority.scope(name)?;
        let serving = self.authority.serving_authority(name, incarnation)?;
        let journal = self.journal.clone();
        Ok(MultiDatabase::new(
            MultiOptions {
                database: incarnation, stream, node: local_address(), lease_micros: 5_000_000, drift_micros: 250_000,
            },
            journal, store, self.kms.clone(), Arc::new(|| SystemClock.now()),
        )?.with_history_journal(self.journal.clone())
            .with_row_custody()?
            .with_activation_scope(scope)?.with_serving_authority(serving))
    }
}

fn namespaces(objects: Uuid, vault: Uuid) -> StorageNamespaces {
    let mut hash = ring::digest::Context::new(&ring::digest::SHA256);
    hash.update(b"rtdb.multi/application-key-vault/v1\0");
    hash.update(vault.as_bytes());
    StorageNamespaces { objects, keys: hash.finish().as_ref().try_into().expect("a SHA-256 digest has 32 bytes") }
}

async fn retirement_residence(
    directory: &dyn Directory, name: &str, org: &str, installation: Uuid, namespaces: StorageNamespaces,
) -> Result<DeploymentRecord> {
    let record = directory.deployment_by_name(name).await?.ok_or_else(not_held)?;
    if record.id != installation.to_string() || record.name != name || record.org != org
        || record.lineage != record.id || record.parent.is_some() || record.incarnation != 1
        || !record.ensemble.is_empty() || !record.linearizable_reads || record.storage_namespaces != Some(namespaces)
    {
        return Err(retirement_scope());
    }
    let now = rtdb_directory::now_ms();
    if !matches!(record.lifecycle, Lifecycle::Live | Lifecycle::Quarantined) || record.move_from.is_some()
        || record.active_move(now).is_some() || record.has_live_suffix_pins(now)
    {
        return Err(not_held());
    }
    Ok(record)
}

fn retirement_scope() -> Anomaly {
    Anomaly::incorrect("rtdb.multi/disposal-identity", "The retirement does not name the original application residence")
}

fn application_keys(settings: &NodeConfiguration) -> Result<Arc<FileKms>> {
    let key_vault = settings.key_vaults.v1_checkpoint.as_ref()
        .filter(|path| path.is_absolute()).ok_or_else(|| Anomaly::incorrect(
            "rtdb.multi/application-key-vault", "The cell application requires its original generation key vault",
        ))?;
    Ok(Arc::new(FileKms::open(key_vault, || SystemClock.now().0)?))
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
    pub(crate) fn new(record: &DeploymentRecord) -> Self {
        Self {
            deployment: record.id.clone(),
            incarnation: record.incarnation,
            epoch: record.epoch,
            version: record.version,
        }
    }

    fn same_holding(&self, record: &DeploymentRecord) -> bool {
        record.id == self.deployment && record.incarnation == self.incarnation && record.epoch == self.epoch
    }

    pub(crate) fn confirms_claim(&self, observed: &DeploymentRecord, member: &MemberId, namespaces: StorageNamespaces) -> bool {
        self.same_holding(observed) && observed.version > self.version
            && observed.holder.as_ref() == Some(member) && !observed.is_resident_idle()
            && observed.writer_pool().is_some() && observed.ensemble.is_empty()
            && observed.storage_namespaces == Some(namespaces)
    }

    pub(crate) fn assignment(
        &self, application: Uuid, observed: Option<&DeploymentRecord>, member: &MemberRecord, now: i64,
    ) -> Option<DirectoryAssignment> {
        let record = observed?;
        (self.same_holding(record)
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
    use rtdb_directory::{MemberPool, MemberRole, MemberState};

    #[tokio::test]
    async fn retirement_requires_the_original_application_residence() {
        let directory = rtdb_directory::MemoryDirectory::new();
        let installation = Uuid::new_v4();
        let files = tempfile::tempdir().unwrap();
        let path = files.path().join("keys");
        FileKms::create_directory(&path).unwrap();
        let kms = FileKms::open(&path, || SystemClock.now().0).unwrap();
        assert!(kms.recovery_vault_identity().await.is_err());
        assert!(!path.join("recovery-vault-id").exists());
        let vault = kms.enroll_recovery_vault().await.unwrap();
        assert_eq!(kms.recovery_vault_identity().await.unwrap(), vault);
        let namespaces = namespaces(Uuid::new_v4(), vault);
        let mut record = crate::admin::installation_record(installation, "example", "organization").unwrap();
        record.storage_namespaces = Some(namespaces);
        let record = directory.create_deployment(record).await.unwrap();
        let resolve = |org, id, storage| retirement_residence(directory.as_ref(), "example", org, id, storage);
        assert_eq!(resolve("organization", installation, namespaces).await.unwrap(), record);
        assert!(resolve("other", installation, namespaces).await.is_err());
        assert!(resolve("organization", Uuid::new_v4(), namespaces).await.is_err());
        assert!(resolve("organization", installation, StorageNamespaces { keys: [9; 32], ..namespaces }).await.is_err());
    }

    #[test]
    fn ambiguous_claim_requires_the_exact_applied_placement() {
        let namespaces = StorageNamespaces { objects: Uuid::new_v4(), keys: [7; 32] };
        let member = MemberId("worker".into());
        let mut proposed = DeploymentRecord::new("example", "organization", Vec::new(), 0);
        proposed.holder = Some(member.clone());
        proposed.epoch = 4;
        proposed.version = 8;
        proposed.storage_namespaces = Some(namespaces);
        let claim = HoldingPlacement::new(&proposed);
        assert!(!claim.confirms_claim(&proposed, &member, namespaces));
        let mut observed = proposed.clone();
        observed.version += 1;
        assert!(claim.confirms_claim(&observed, &member, namespaces));
        observed.incarnation += 1;
        assert!(!claim.confirms_claim(&observed, &member, namespaces));
        observed.incarnation = proposed.incarnation;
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
