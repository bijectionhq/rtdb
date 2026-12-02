use std::num::NonZeroU64;

use rtdb_lineage::ApplicationStream;
use rtdb_storage::ObjectKey;
use rtdb_stream_journal::{JournalError, Lsn};

use crate::multi::activation::{ActivationAuthority, AliasArchivePlan, Binding, HostedDurability, HostedPreparation, HostedReservation};

use super::*;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AliasDestination {
    pub name: String,
    pub installation: Uuid,
    pub organization: String,
    pub attempt: NonZeroU64,
    pub object_namespace: Uuid,
    pub key_namespace: [u8; 32],
}

#[async_trait::async_trait]
pub trait AliasArchivePlacement: Sync {
    async fn reserve(&self, destination: &AliasDestination, published: bool) -> Result<()>;
    async fn publish(&self, destination: &AliasDestination) -> Result<()>;
}

#[derive(Clone, Debug)]
pub struct RecoverAlias {
    destination: HostedDatabase,
    reservation: HostedReservation,
    source: LineageSource,
    source_incarnation: Uuid,
    operation: Uuid,
    archive: PathBuf,
    archive_vault: PathBuf,
}

impl RecoverAlias {
    pub fn parse(mut fields: BTreeMap<String, String>) -> Result<Self> {
        if !fields.contains_key("--database") { return Err(arguments_error()); }
        let destination = HostedDatabase::parse(&mut fields)?;
        let archive = backup_field(&mut fields, "--archive")?.into();
        let archive_vault = backup_field(&mut fields, "--archive-key-vault")?.into();
        let source_incarnation = backup_uuid(&backup_field(&mut fields, "--incarnation")?)?;
        let source = LineageSource::parse(&mut fields)?;
        let operation = backup_uuid(&backup_field(&mut fields, "--operation-id")?)?;
        let installation = backup_uuid(&backup_field(&mut fields, "--installation")?)?;
        let org = backup_field(&mut fields, "--organization")?;
        let attempt = backup_field(&mut fields, "--install-attempt")?.parse::<NonZeroU64>().map_err(|_| arguments_error())?;
        if !fields.is_empty() || org.is_empty() || installation == source_incarnation { return Err(arguments_error()); }
        let reservation = HostedReservation { installation, org, attempt };
        Ok(Self { destination, reservation, source, source_incarnation, operation, archive, archive_vault })
    }

    pub async fn run(self, placement: &dyn AliasArchivePlacement) -> Result<Value> {
        let authority = ActivationAuthority::for_bound_cell_operator(&self.destination.journal).await?;
        self.restore(&authority, placement).await
    }

    pub(in crate::multi::portable_backup) async fn restore(
        &self, authority: &ActivationAuthority, placement: &dyn AliasArchivePlacement,
    ) -> Result<Value> {
        let destination = &self.destination;
        let journal = root_stream::connect_journal(&destination.journal)?;
        if !self.source.anchor.independent_of(journal.anchor()) { return Err(invalid_alias()); }
        let source_keys = Arc::new(FileKms::open(&self.archive_vault, || SystemClock.now().0)?);
        let destination_keys = Arc::new(FileKms::open(&destination.key_vault, || SystemClock.now().0)?);
        let vault = destination_keys.enroll_recovery_vault().await?;
        if source_keys.recovery_vault_identity().await? == vault { return Err(invalid_alias()); }
        let archive = read_archive(&self.archive)?;
        let source = ApplicationStream { stream: self.source.stream, anchor: &self.source.anchor };
        let backup = PortableBackup::verify_history_for(&archive, self.source_incarnation, source, source_keys).await?.into_backup();
        let plan = AliasArchivePlan { operation: self.operation, source: backup.signed_source_cut(), manifest: backup.manifest_sha256() };
        let published = authority.check_alias_archive(&destination.name, &self.reservation, plan).await?.is_some();
        let root = ObjectKey::new("multi")?;
        let remotes = BTreeMap::new();
        let inventory = destination.objects.versioned_inventory(&root, &remotes).await?;
        inventory.require_versioned().await?;
        let io = IoRegion::new();
        let mut writes = IoRegion::new();
        let open = async {
            let store = destination.objects.open(&root, &remotes, io.clone()).await?;
            let object_namespace = activation::commission_storage_namespace(store.as_ref()).await?;
            let key_namespace = HostedDurability::vault_namespace(vault);
            let media = HostedDurability::new(journal.anchor(), object_namespace, key_namespace)?;
            let reservation = &self.reservation;
            let target = AliasDestination {
                name: destination.name.clone(), installation: reservation.installation,
                organization: reservation.org.clone(), attempt: reservation.attempt, object_namespace, key_namespace,
            };
            if let Err(error) = placement.reserve(&target, published).await {
                if published || authority.check_alias_archive(&destination.name, reservation, plan).await?.is_none() {
                    return Err(error);
                }
                placement.reserve(&target, true).await?;
            }
            let prepared = authority.prepare_alias_archive(&destination.name, reservation.clone(), &journal, media, plan).await?;
            Ok::<_, Anomaly>((target, store, prepared))
        }.await;
        let (target, store, prepared) = match open {
            Ok(open) => open,
            Err(error) => { io.close_and_wait().await; return Err(error); }
        };
        let staged = async {
            let HostedPreparation::NeedsCommissioning(genesis) = prepared else {
                return authority.binding(&destination.name).await.map(|binding| (binding, None));
            };
            let stream = genesis.stream_id();
            let incarnation = Uuid::from_u128(stream.0);
            let binding = Binding { incarnation, revision: 1 };
            let uploads = inventory.staging_uploads(authority.identity(), incarnation)?;
            let stage_store = match uploads.begin().await? {
                Some(region) => {
                    Arc::get_mut(&mut writes).expect("the archive installation has its own I/O region").track_publications(region);
                    destination.objects.open_cell(&root, &remotes, writes.clone()).await?
                }
                None => store,
            };
            let (database, _) = destination.open(incarnation, authority.scope(&destination.name)?, stage_store, destination_keys)?;
            let mut database = database.with_stream_genesis(genesis)?.with_staged_prepared_restore();
            match journal.head(stream).await {
                Ok(Lsn(0)) | Err(JournalError::NotFound) => database.create().await?,
                Ok(_) => (),
                Err(error) => return Err(activation_journal_error(error)),
            }
            if database.installed_backup().await?.is_none() {
                if uploads.is_closed().await? { return Err(invalid_alias()); }
                database.begin_staged_restore(self.operation).await?;
            }
            let installed = database.install_portable_backup_holding_journal(backup, self.operation).await?;
            Ok((binding, Some((uploads, installed))))
        }.await;
        writes.close_and_wait().await;
        io.close_and_wait().await;
        let certified = async {
            let (binding, installed) = staged?;
            if let Some((uploads, installed)) = installed {
                uploads.close().await?;
                authority.publish_alias_archive(&destination.name, binding, &journal, plan, &installed).await?;
            }
            Ok::<_, Anomaly>(binding)
        }.await;
        let binding = match certified {
            Ok(binding) => binding,
            Err(error) => authority.check_alias_archive(&destination.name, &self.reservation, plan).await?.ok_or(error)?,
        };
        placement.publish(&target).await?;
        Ok(json!({ "database": destination.name, "installation": self.reservation.installation, "binding": binding,
            "source_cut": plan.source, "operation": self.operation, "manifest_sha256": digest_hex(&plan.manifest) }))
    }
}

fn invalid_alias() -> Anomaly {
    Anomaly::incorrect("rtdb/backup-alias", "Archive recovery requires a fresh alias and independent destination custody")
}

fn activation_journal_error(error: JournalError) -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb/backup-alias-journal", error.to_string())
}
