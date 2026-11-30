use std::io::Read;

use rtdb_db::{PortableBackup, RecoveryBackup, SalvageSource, VerifiedBackup};
use rtdb_lineage::ApplicationStream;
use rtdb_stream_journal::{JournalTrustAnchor, authenticated::CatalogRoot};
use serde_json::{Value, json};

use super::*;

#[cfg(feature = "backup-object-holds")]
mod hosted_export;
#[cfg(feature = "backup-object-holds")]
mod held_objects;
#[cfg(feature = "backup-object-holds")]
mod lineage;
#[cfg(feature = "backup-object-holds")]
mod staged;
#[cfg(all(unix, feature = "backup-object-holds"))]
mod settle_objects;

pub const MULTI_BACKUP_HELP: &str = "\
Usage: rtdb multi-backup export --data DIR --archive FILE [--journal FILE]
       rtdb multi-backup restore --data DIR --incarnation UUID --source-data DIR --source-journal FILE
                                 [--archive FILE] [--journal FILE]
       rtdb multi-backup export --data DIR --archive FILE --journal-url URL --tls-dir DIR [--immutable-streams] [--authority-id UUID [--cell-id UUID]]
       rtdb multi-backup restore --data DIR --archive FILE --incarnation UUID --source-key-vault DIR
                                 [--journal-url URL --tls-dir DIR] [--immutable-streams] [--authority-id UUID [--cell-id UUID]
                                 [--operation-id UUID]]
       rtdb multi-backup lineage-inclusion --archive FILE --application-anchor FILE --application-stream HEX --position N
       rtdb multi-backup lineage-inclusion-held --authority-id UUID --authority-journal FILE
                    --expected-incarnation UUID --expected-revision N [--database NAME]
                    --application-anchor FILE --application-stream HEX --position N --bucket BUCKET [--region REGION] [--s3-endpoint URL]
       rtdb multi-backup export-hosted --archive FILE --incarnation UUID --authority-id UUID [--cell-id UUID]
                    [--database NAME]
                    --journal FILE --key-vault DIR --bucket BUCKET [--region REGION] [--s3-endpoint URL]
       rtdb multi-backup stage --source-journal FILE --source-cell-id UUID --source-bucket BUCKET
                    --source-key-vault DIR [--archive FILE] --operation-id UUID
                    --expected-incarnation UUID --expected-revision REVISION [--database NAME]
                    --journal FILE --key-vault DIR --bucket BUCKET [--region REGION] [--s3-endpoint URL]
                    [--source-region REGION] [--source-s3-endpoint URL]
       rtdb multi-backup stage --archive FILE --source-key-vault DIR --operation-id UUID
                    --expected-incarnation UUID --expected-revision REVISION [--database NAME]
                    --journal-url URL --tls-dir DIR --key-vault DIR --bucket BUCKET [--region REGION] [--s3-endpoint URL]
       rtdb multi-backup verify-object-holds [--archive FILE] --incarnation UUID --authority-id UUID [--cell-id UUID]
                    [--database NAME]
                    --journal FILE --key-vault DIR --bucket BUCKET [--region REGION] [--s3-endpoint URL]
                    [--readback FILE] [--stage-receipt FILE]
       rtdb multi-backup acquire-object-holds [--archive FILE] --incarnation UUID --authority-id UUID --cell-id UUID
                    [--database NAME]
                    --journal FILE --key-vault DIR --bucket BUCKET [--region REGION] [--s3-endpoint URL]
                    --stage-receipt FILE
       rtdb multi-backup attest [--archive FILE] --incarnation UUID --authority-id UUID --cell-id UUID
                    [--database NAME]
                    --journal FILE --key-vault DIR --bucket BUCKET [--region REGION] [--s3-endpoint URL]
                    --readback FILE --stage-receipt FILE --attestation-signing-key PKCS8
       rtdb multi-backup release-object-holds --readback FILE --installation-proof FILE --authority-socket PATH
                    --bucket BUCKET [--region REGION] [--s3-endpoint URL]
       rtdb multi-backup abandon-object-acquisition --authority-socket PATH
                    (--stage-receipt FILE | --authority-id UUID --incarnation UUID)
                    --journal FILE --key-vault DIR
                    --bucket BUCKET [--region REGION] [--s3-endpoint URL]
Export and restore operate on stopped, local RTDB Multi development data.
Writer-driven restore selects the greatest restorable cut from certified survivors and the optional archive.
Restore with an --operation-id writes that recovery's custody hold beside the restored checkpoint, which attest then reads.
Export-hosted reads one commissioned immutable source and its original S3 allocation.
Stage installs a pending activation's backup in S3 and holds its destination key.
Verify-object-holds reads a staged immutable journal and an S3 allocation.
Pass a saved readback to reopen and verify its exact S3 versions.
Acquire-object-holds selects and retains the staged backup's exact S3 versions, then emits their verified readback.
Abandon-object-acquisition settles superseded staging and acquisitions at the original providers, and deletes the abandoned candidate's stream with a writer identity.
Hosted backup commands require the backup-object-holds build feature.
Attest emits the signed installation proof for the activation broker and requires Unix. It reads the custody hold and writes nothing to the journal.
Release-object-holds settles an abandoned candidate or a published candidate with a replacement checkpoint. It requires Unix.
Abandon-object-acquisition retires the versions selected by an abandoned candidate's saved acquisition. It requires Unix.
These commands run without a serving listener.
";

#[derive(Clone, Debug)]
enum Operation {
    Export,
    Restore { incarnation: Uuid, source: RestoreFrom },
}

#[derive(Clone, Debug)]
enum RestoreFrom {
    Portable { source_key_vault: PathBuf },
    Bound { data: PathBuf, journal: PathBuf },
}

#[derive(Clone, Debug)]
struct LocalBackupOptions {
    operation: Operation,
    data: PathBuf,
    archive: Option<PathBuf>,
    journal: Option<(String, PathBuf)>,
    journal_binding: Option<PathBuf>,
    immutable_streams: bool,
    activation_scope: Option<ActivationScope>,
    /// The recovery whose custody hold a restore writes beside the restored checkpoint.
    hold_operation: Option<Uuid>,
}

#[derive(Clone, Debug)]
pub struct MultiBackupOptions(BackupCommand);

#[derive(Clone, Debug)]
enum LineageSource {
    Catalog(CatalogRoot),
    Signed { anchor: JournalTrustAnchor, stream: StreamId },
}

#[derive(Clone, Debug)]
enum BackupCommand {
    Local(LocalBackupOptions),
    LineageInclusion {
        archive: PathBuf,
        source: LineageSource,
        position: legacy_journal::Lsn,
    },
    #[cfg(feature = "backup-object-holds")]
    HeldLineageInclusion(lineage::HeldInclusion),
    #[cfg(feature = "backup-object-holds")]
    HostedExport(hosted_export::Export),
    #[cfg(feature = "backup-object-holds")]
    Stage(staged::Stage),
    #[cfg(feature = "backup-object-holds")]
    VerifyObjects(held_objects::Verifier),
    #[cfg(feature = "backup-object-holds")]
    AcquireObjects(held_objects::Acquirer),
    #[cfg(all(unix, feature = "backup-object-holds"))]
    AttestObjects(held_objects::Attester),
    #[cfg(all(unix, feature = "backup-object-holds"))]
    ReleaseObjects(settle_objects::Release),
    #[cfg(all(unix, feature = "backup-object-holds"))]
    AbandonAcquisition(held_objects::Abandon),
}

impl MultiBackupOptions {
    pub(crate) fn parse(mut arguments: impl Iterator<Item = String>) -> Result<Self> {
        let operation = arguments.next().ok_or_else(arguments_error)?;
        let mut fields = BTreeMap::new();
        let mut immutable_streams = false;
        while let Some(name) = arguments.next() {
            if name == "--immutable-streams" && !immutable_streams {
                immutable_streams = true;
                continue;
            }
            let value = arguments.next().ok_or_else(arguments_error)?;
            if name == "--immutable-streams" || !name.starts_with("--") || value.starts_with("--") || fields.insert(name, value).is_some() {
                return Err(arguments_error());
            }
        }
        if operation == "lineage-inclusion" {
            let archive = fields.remove("--archive").ok_or_else(arguments_error)?.into();
            let source = match (
                fields.remove("--catalog-root"),
                fields.remove("--application-anchor"),
                fields.remove("--application-stream"),
            ) {
                (Some(root), None, None) => LineageSource::Catalog(CatalogRoot(activation::operator::hex_digest(root)?)),
                (None, Some(anchor), Some(stream)) => LineageSource::Signed {
                    anchor: JournalTrustAnchor::read(Path::new(&anchor)).map_err(|_| arguments_error())?,
                    stream: rtdb_stream_journal::text::stream_from_text(&stream).ok_or_else(arguments_error)?,
                },
                _ => return Err(arguments_error()),
            };
            let position = fields.remove("--position").and_then(|value| value.parse::<u64>().ok())
                .filter(|position| *position > 0).ok_or_else(arguments_error)?;
            if immutable_streams || !fields.is_empty() {
                return Err(arguments_error());
            }
            return Ok(Self(BackupCommand::LineageInclusion {
                archive,
                source,
                position: legacy_journal::Lsn(position),
            }));
        }
        if matches!(operation.as_str(), "export-hosted" | "stage" | "verify-object-holds" | "lineage-inclusion-held"
            | "acquire-object-holds" | "attest" | "release-object-holds" | "abandon-object-acquisition")
        {
            if immutable_streams { return Err(arguments_error()); }
            #[cfg(feature = "backup-object-holds")]
            return Ok(Self(match operation.as_str() {
                "export-hosted" => BackupCommand::HostedExport(hosted_export::Export::parse(fields)?),
                "stage" => BackupCommand::Stage(staged::Stage::parse(fields)?),
                "lineage-inclusion-held" => BackupCommand::HeldLineageInclusion(lineage::HeldInclusion::parse(fields)?),
                "verify-object-holds" => BackupCommand::VerifyObjects(held_objects::Verifier::parse(fields)?),
                "acquire-object-holds" => BackupCommand::AcquireObjects(held_objects::Acquirer::parse(fields)?),
                #[cfg(unix)]
                "release-object-holds" => BackupCommand::ReleaseObjects(settle_objects::Release::parse(fields)?),
                #[cfg(unix)]
                "abandon-object-acquisition" => BackupCommand::AbandonAcquisition(held_objects::Abandon::parse(fields)?),
                #[cfg(unix)]
                _ => BackupCommand::AttestObjects(held_objects::Attester::parse(fields)?),
                #[cfg(not(unix))]
                _ => return Err(Anomaly::unsupported("rtdb/backup-attestation", "Hosted attestation and hold release require Unix")),
            }));
            #[cfg(not(feature = "backup-object-holds"))]
            return Err(Anomaly::unsupported("rtdb/backup-object-holds", "Hosted backup commands require the backup-object-holds build feature"));
        }
        let data = fields.remove("--data").ok_or_else(arguments_error)?.into();
        let archive = fields.remove("--archive").map(PathBuf::from);
        let journal_binding = fields.remove("--journal").map(PathBuf::from);
        let journal = match (fields.remove("--journal-url"), fields.remove("--tls-dir")) {
            (Some(url), Some(directory)) => Some((url, directory.into())),
            (None, None) => None,
            _ => return Err(arguments_error()),
        };
        if journal_binding.is_some() && journal.is_some() {
            return Err(arguments_error());
        }
        if immutable_streams && !journal.as_ref().is_some_and(|(url, _)| url.starts_with(CONSENSUS_SCHEME)) {
            return Err(arguments_error());
        }
        let cell = fields.remove("--cell-id").map(|cell| {
            Uuid::parse_str(&cell).ok().filter(|cell| !cell.is_nil()).ok_or_else(arguments_error)
        }).transpose()?;
        let activation_scope = fields.remove("--authority-id").map(|authority_id| {
            if !immutable_streams {
                return Err(arguments_error());
            }
            let authority_id = Uuid::parse_str(&authority_id).map_err(|_| arguments_error())?;
            ActivationScope::for_cell(authority_id, DEVELOPMENT_DATABASE, cell)
        }).transpose()?;
        if cell.is_some() && activation_scope.is_none() {
            return Err(arguments_error());
        }
        let hold_operation = fields.remove("--operation-id").map(|operation| {
            Uuid::parse_str(&operation).ok().filter(|id| !id.is_nil()).ok_or_else(arguments_error)
        }).transpose()?;
        if hold_operation.is_some() && (activation_scope.is_none() || operation != "restore") {
            return Err(arguments_error());
        }
        let operation = match operation.as_str() {
            "export" if archive.is_some() => Operation::Export,
            "restore" => {
                let incarnation = fields.remove("--incarnation")
                    .and_then(|value| Uuid::parse_str(&value).ok())
                    .filter(|id| !id.is_nil())
                    .ok_or_else(arguments_error)?;
                let source = match (
                    fields.remove("--source-journal"),
                    fields.remove("--source-data"),
                    fields.remove("--source-key-vault"),
                ) {
                    (Some(source_journal), Some(source_data), None) if journal.is_none() => {
                        RestoreFrom::Bound { data: source_data.into(), journal: source_journal.into() }
                    }
                    (None, None, Some(source_key_vault)) if archive.is_some() && journal_binding.is_none() => {
                        RestoreFrom::Portable { source_key_vault: source_key_vault.into() }
                    }
                    _ => return Err(arguments_error()),
                };
                Operation::Restore { incarnation, source }
            }
            _ => return Err(arguments_error()),
        };
        if !fields.is_empty() { return Err(arguments_error()); }
        Ok(Self(BackupCommand::Local(LocalBackupOptions { operation, data, archive, journal, journal_binding, immutable_streams, activation_scope, hold_operation })))
    }

    pub async fn run(self, apple_sync: rtdb_storage::AppleSync) -> Result<Value> {
        match self.0 {
            BackupCommand::Local(options) => options.run(apple_sync).await,
            BackupCommand::LineageInclusion { archive, source, position } => {
                let bytes = read_archive(&archive)?;
                let missing = || Anomaly::incorrect("rtdb/lineage-proof", "The backup does not contain this lineage position");
                let proof = match source {
                    LineageSource::Catalog(root) => {
                        let archive = PortableBackup::lineage_archive(&bytes, root)?.ok_or_else(|| Anomaly::incorrect(
                            "rtdb/lineage-proof", "The backup carries no authenticated lineage cut",
                        ))?;
                        serde_json::to_value(archive.inclusion(position).map_err(|_| missing())?)
                    }
                    LineageSource::Signed { anchor, stream } => {
                        let archive = PortableBackup::history_archive(&bytes, ApplicationStream { stream, anchor: &anchor })?;
                        serde_json::to_value(archive.inclusion(position).map_err(|_| missing())?)
                    }
                };
                proof.map_err(|_| Anomaly::incorrect("rtdb/lineage-proof", "The lineage proof could not be encoded"))
            }
            #[cfg(feature = "backup-object-holds")]
            BackupCommand::HostedExport(export) => export.run(apple_sync).await,
            #[cfg(feature = "backup-object-holds")]
            BackupCommand::HeldLineageInclusion(inclusion) => inclusion.run().await,
            #[cfg(feature = "backup-object-holds")]
            BackupCommand::Stage(stage) => stage.run().await,
            #[cfg(feature = "backup-object-holds")]
            BackupCommand::VerifyObjects(verifier) => verifier.run().await,
            #[cfg(feature = "backup-object-holds")]
            BackupCommand::AcquireObjects(acquirer) => acquirer.run().await,
            #[cfg(all(unix, feature = "backup-object-holds"))]
            BackupCommand::AttestObjects(attester) => attester.run().await,
            #[cfg(all(unix, feature = "backup-object-holds"))]
            BackupCommand::ReleaseObjects(release) => release.run().await,
            #[cfg(all(unix, feature = "backup-object-holds"))]
            BackupCommand::AbandonAcquisition(abandon) => abandon.run().await,
        }
    }
}

#[cfg(feature = "backup-object-holds")]
#[derive(Clone, Debug)]
struct HostedDatabase {
    name: String,
    journal: HostedJournal,
    key_vault: PathBuf,
    objects: rtdb_s3::S3Config,
}

#[cfg(feature = "backup-object-holds")]
#[derive(Clone, Debug)]
enum HostedJournal {
    Bound(crate::config::JournalFile),
    Consensus { url: String, tls: PathBuf },
}

#[cfg(feature = "backup-object-holds")]
impl HostedJournal {
    fn connection_digest(&self) -> Result<[u8; 32]> {
        match self {
            Self::Bound(binding) => activation::destination::DestinationJournal::bound_digest(binding),
            Self::Consensus { url, tls } => {
                let credentials = crate::cli::journal_credentials(tls)?;
                Ok(activation::destination::DestinationJournal::connect(url, &credentials)?.connection_sha256)
            }
        }
    }
}

#[cfg(feature = "backup-object-holds")]
impl HostedDatabase {
    fn parse(fields: &mut BTreeMap<String, String>) -> Result<Self> {
        let name = fields.remove("--database").unwrap_or_else(|| DEVELOPMENT_DATABASE.to_owned());
        if name.is_empty() { return Err(arguments_error()); }
        let journal = match (fields.remove("--journal"), fields.remove("--journal-url"), fields.remove("--tls-dir")) {
            (Some(file), None, None) => HostedJournal::Bound(crate::config::JournalFile::read(Path::new(&file))?),
            (None, Some(url), Some(tls)) if url.starts_with(CONSENSUS_SCHEME) => HostedJournal::Consensus { url, tls: tls.into() },
            _ => return Err(arguments_error()),
        };
        let key_vault = backup_field(fields, "--key-vault")?.into();
        let objects = hosted_s3(fields)?;
        Ok(Self { name, journal, key_vault, objects })
    }

    async fn open(
        &self, incarnation: Uuid, scope: ActivationScope, store: Arc<dyn ObjectStore>, keys: Arc<FileKms>,
        create: bool,
    ) -> Result<(MultiDatabase, Arc<dyn Journal>)> {
        let (journal, stream, history, batch, authenticated) = match &self.journal {
            HostedJournal::Bound(binding) => {
                let (history, root) = root_stream::connect_reader_binding(binding).await?;
                let key = BindingKey::Incarnation { incarnation };
                let stream = if create { root.bind(key).await? } else { root.lookup(&key).await?.ok_or_else(backup_source)? };
                let journal: Arc<dyn Journal> = Arc::new(legacy_journal::ContractAsLegacy::bound((*history).clone()));
                (journal, stream, Some(history), None, None)
            }
            HostedJournal::Consensus { url, tls } => {
                let credentials = crate::cli::journal_credentials(tls)?;
                let JournalBackend { journal, batch, authenticated, .. } = connect_consensus_journal(url, &credentials)?;
                (journal, rtdb_db::legacy_stream(incarnation), None, batch, authenticated)
            }
        };
        let mut database = MultiDatabase::new(
            MultiOptions {
                database: incarnation, stream, node: Ipv4Addr::LOCALHOST.into(),
                lease_micros: WRITER_LEASE_MICROS, drift_micros: CLOCK_DRIFT_MICROS,
            },
            Arc::clone(&journal), store, keys, Arc::new(|| SystemClock.now()),
        )?.with_activation_scope(scope)?.with_manifest_budget(MemoryBudget::new(PortableBackup::MAX_BYTES));
        if let Some(history) = history {
            database = database.with_history_journal(history);
        } else {
            database = database.with_immutable_journal();
            if let Some(authenticated) = authenticated.filter(|_| create) {
                database = database.with_authenticated_journal(authenticated, rtdb_db::NewStream::Authenticated);
            }
            if let Some(batch) = batch { database = database.with_batch_appender(batch); }
        }
        Ok((database, journal))
    }
}

#[cfg(feature = "backup-object-holds")]
fn hosted_s3(fields: &mut BTreeMap<String, String>) -> Result<rtdb_s3::S3Config> {
    let mut objects = rtdb_s3::S3Config::new(backup_field(fields, "--bucket")?);
    objects.region = fields.remove("--region");
    objects.endpoint = fields.remove("--s3-endpoint");
    Ok(objects)
}

#[cfg(feature = "backup-object-holds")]
fn backup_field(fields: &mut BTreeMap<String, String>, name: &str) -> Result<String> {
    fields.remove(name).ok_or_else(arguments_error)
}

#[cfg(feature = "backup-object-holds")]
fn backup_uuid(value: &str) -> Result<Uuid> {
    Uuid::parse_str(value).ok().filter(|id| !id.is_nil()).ok_or_else(arguments_error)
}

impl LocalBackupOptions {
    async fn run(self, apple_sync: rtdb_storage::AppleSync) -> Result<Value> {
        let binding = self.journal_binding.as_deref().map(crate::config::JournalFile::read).transpose()?;
        let (incarnation, backup) = match &self.operation {
            Operation::Restore { incarnation, source } => {
                let selected = match source {
                    RestoreFrom::Portable { source_key_vault } => {
                        let keys = Arc::new(FileKms::open(source_key_vault, || SystemClock.now().0)?);
                        let archive = read_archive(self.archive_path()?)?;
                        PortableBackup::verify(&archive, keys).await?
                    }
                    RestoreFrom::Bound { data, journal } => {
                        self.select_bound_backup(data, &crate::config::JournalFile::read(journal)?, apple_sync)
                            .await?.into_backup()
                    }
                };
                if selected.source_basis().incarnation() == *incarnation.as_bytes() {
                    return Err(Anomaly::incorrect("rtdb/restore-same-deployment", "Restore needs a fresh deployment identity"));
                }
                (Some(*incarnation), Some(selected))
            }
            Operation::Export => {
                if self.archive_path()?.try_exists().map_err(io_error)? {
                    return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb/backup-exists", "The portable backup path is already occupied"));
                }
                if !self.data.join("database-id").is_file() || !self.data.join("journal").is_file() {
                    return Err(backup_source());
                }
                if let Some(binding) = &binding {
                    return self.export_bound(binding, apple_sync).await;
                }
                if self.immutable_streams {
                    let (url, directory) = self.journal.as_ref().ok_or_else(arguments_error)?;
                    let connection = crate::cli::development_stream_journal(url, directory, true)?;
                    return self.export_immutable(connection, apple_sync).await;
                }
                (None, None)
            }
        };
        let mut configuration = NodeConfiguration::from_yaml_with_environment("", &|_| None, false)?;
        configuration.apple_sync = apple_sync;
        let journal = match binding {
            Some(binding) => Some(DevelopmentStreamJournal::bound(binding)),
            None => self.journal.as_ref()
                .map(|(url, directory)| crate::cli::development_stream_journal(url, directory, self.immutable_streams))
                .transpose()?,
        };
        let offline_scope = self.activation_scope.map(|scope| {
            let lineage = backup.as_ref().and_then(VerifiedBackup::authenticated_cut).is_some();
            (scope, rtdb_db::NewStream::settling_lineage(lineage))
        });
        let runtime = MultiRuntime::development_with_access(
            &self.data,
            &mut configuration,
            MemoryBudget::new(PortableBackup::MAX_BYTES),
            incarnation,
            journal,
            None,
            offline_scope,
        ).await?;
        let result = self.transfer(&runtime, backup).await;
        runtime.close().await;
        result
    }

    fn archive_path(&self) -> Result<&Path> {
        self.archive.as_deref().ok_or_else(arguments_error)
    }

    async fn export_bound(&self, binding: &crate::config::JournalFile, apple_sync: rtdb_storage::AppleSync) -> Result<Value> {
        let (_lock, incarnation, objects) = stopped_source(&self.data, development_journal_marker(binding))?;
        let (history, root) = root_stream::connect_reader_binding(binding).await?;
        let stream = root.lookup(&BindingKey::Incarnation { incarnation }).await?.ok_or_else(backup_source)?;
        let keys = Arc::new(FileKms::open(&self.data.join("keys"), || SystemClock.now().0)?);
        let io = IoRegion::new();
        let store = Arc::new(LocalStore::open_in(objects, Arc::clone(&io))?.with_apple_sync(apple_sync));
        let journal = Arc::new(legacy_journal::ContractAsLegacy::bound((*history).clone()));
        let backup = async {
            let mut database = MultiDatabase::new(
                MultiOptions {
                    database: incarnation, stream, node: Ipv4Addr::LOCALHOST.into(),
                    lease_micros: WRITER_LEASE_MICROS, drift_micros: CLOCK_DRIFT_MICROS,
                },
                journal, store, keys, Arc::new(|| SystemClock.now()),
            )?.with_history_journal(Arc::clone(&history))
                .with_manifest_budget(MemoryBudget::new(PortableBackup::MAX_BYTES));
            database.portable_backup_with_history(&history).await
        }.await;
        io.close_and_wait().await;
        self.publish(backup?, apple_sync)
    }

    async fn select_bound_backup(
        &self, data: &Path, binding: &crate::config::JournalFile, apple_sync: rtdb_storage::AppleSync,
    ) -> Result<RecoveryBackup> {
        let (_lock, incarnation, objects) = stopped_source(data, development_journal_marker(binding))?;
        let key = BindingKey::Incarnation { incarnation };
        let (history, stream) = root_stream::connect_recovery_reader_binding(binding, &key).await?;
        let stream = stream.ok_or_else(backup_source)?;
        let keys = Arc::new(FileKms::open(&data.join("keys"), || SystemClock.now().0)?);
        let io = IoRegion::new();
        let store = LocalStore::open_in(objects, Arc::clone(&io))?.with_apple_sync(apple_sync);
        let chosen = async {
            let source = SalvageSource {
                journal: &history, stream, database: incarnation, activation_scope: None,
                kms: keys, store: &store,
            };
            let portable = match &self.archive {
                Some(archive) => vec![PortableBackup::verify_history(&read_archive(archive)?, &source).await?],
                None => Vec::new(),
            };
            RecoveryBackup::select(&source, legacy_journal::Lsn(0), portable).await
        }.await;
        io.close_and_wait().await;
        chosen
    }

    async fn export_immutable(&self, connection: DevelopmentStreamJournal, apple_sync: rtdb_storage::AppleSync) -> Result<Value> {
        let (_lock, incarnation, objects) = stopped_source(&self.data, Sha256::digest(connection.url.as_bytes()).into())?;
        let keys = Arc::new(FileKms::open(&self.data.join("keys"), || SystemClock.now().0)?);
        let JournalBackend { journal, batch, authenticated, .. } =
            connect_consensus_journal(&connection.url, &connection.credentials)?;
        let stream = StreamId(incarnation.as_u128());
        if journal.head(stream).await.map_err(|error| match error {
            JournalError::NotFound => backup_source(),
            error => Anomaly::new(AnomalyCategory::Unavailable, "rtdb/journal-unavailable", error.to_string()),
        })?.0 == 0 {
            return Err(backup_source());
        }
        let io = IoRegion::new();
        let store = Arc::new(LocalStore::open_in(objects, Arc::clone(&io))?.with_apple_sync(apple_sync));
        let mut database = MultiDatabase::new(
            MultiOptions {
                database: incarnation,
                stream: rtdb_db::legacy_stream(incarnation),
                node: Ipv4Addr::LOCALHOST.into(),
                lease_micros: WRITER_LEASE_MICROS,
                drift_micros: CLOCK_DRIFT_MICROS,
            },
            journal,
            store,
            keys,
            Arc::new(|| SystemClock.now()),
        )?
            .with_immutable_journal()
            .with_manifest_budget(MemoryBudget::new(PortableBackup::MAX_BYTES));
        if let Some(batch) = batch {
            database = database.with_batch_appender(batch);
        }
        if let Some(scope) = self.activation_scope {
            database = database.with_activation_scope(scope)?;
            if let Some(journal) = authenticated {
                database = database.with_authenticated_journal(journal, rtdb_db::NewStream::Immutable);
            }
        }
        let backup = database.portable_backup().await;
        io.close_and_wait().await;
        self.publish(backup?, apple_sync)
    }

    async fn transfer(&self, runtime: &MultiRuntime, backup: Option<VerifiedBackup>) -> Result<Value> {
        let database = runtime.ensure_driver(DEVELOPMENT_DATABASE, runtime.bootstrap[DEVELOPMENT_DATABASE]).await?;
        let live = BTreeSet::from([runtime.backends.node]);
        tokio::time::timeout(Duration::from_secs(12), async {
            loop {
                if matches!(database.tick(&live).await?, Role::Writer(_)) { return Ok::<(), Anomaly>(()); }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }).await.map_err(|_| Anomaly::new(AnomalyCategory::Busy, "rtdb/backup-writer", "The local Multi writer lease did not become available"))??;

        match backup {
            Some(backup) => {
                let cut = backup.signed_source_cut();
                let manifest = backup.manifest_sha256();
                let installed = match self.hold_operation {
                    Some(operation) => database.install_portable_backup_holding_journal(backup, operation).await?,
                    None => database.install_portable_backup(backup).await?,
                };
                let mut reply = json!({
                    "source_incarnation": installed.source_incarnation(),
                    "source_lsn": installed.source_lsn().0,
                    "source_position": installed.source_basis().position(),
                    "destination_incarnation": Uuid::from_bytes(installed.destination_basis().incarnation()),
                    "destination_position": installed.destination_basis().position(),
                    "manifest_sha256": digest_hex(&installed.manifest_sha256()),
                });
                if let Some(cut) = cut {
                    if installed.signed_source_cut() != Some(cut) || installed.manifest_sha256() != manifest {
                        return Err(Anomaly::fault("rtdb/backup-cut-mismatch", "The destination installed another recovery cut"));
                    }
                    reply["source_cut"] = json!(cut);
                }
                Ok(reply)
            }
            None => self.publish(database.portable_backup().await?, runtime.backends.store.apple_sync()),
        }
    }

    fn publish(&self, backup: PortableBackup, apple_sync: rtdb_storage::AppleSync) -> Result<Value> {
        export_archive(self.archive_path()?, backup, apple_sync)
    }
}


fn stopped_source(data: &Path, expected: [u8; 32]) -> Result<(File, Uuid, PathBuf)> {
    let mut journal_marker = File::open(data.join("journal")).map_err(io_error)?;
    match fs2::FileExt::try_lock_exclusive(&journal_marker) {
        Ok(()) => (),
        Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
            return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb.multi/development-journal",
                "Multi development data already has a local writer"));
        }
        Err(error) => return Err(io_error(error)),
    }
    if read_marker::<32>(&mut journal_marker)? != expected {
        return Err(invalid("Multi development data belongs to another journal root"));
    }
    let mut database_marker = File::open(data.join("database-id")).map_err(io_error)?;
    let incarnation = Uuid::from_bytes(read_marker(&mut database_marker)?);
    let objects = data.join("objects");
    if incarnation.is_nil() || !objects.is_dir() {
        return Err(backup_source());
    }
    Ok((journal_marker, incarnation, objects))
}

fn export_archive(path: &Path, backup: PortableBackup, apple_sync: rtdb_storage::AppleSync) -> Result<Value> {
    let bytes = backup.into_bytes();
    let digest: [u8; 32] = Sha256::digest(&bytes).into();
    publish_archive(path, &bytes, apple_sync)?;
    Ok(json!({ "manifest_sha256": digest_hex(&digest) }))
}

fn read_marker<const N: usize>(file: &mut File) -> Result<[u8; N]> {
    if !file.metadata().map_err(io_error)?.is_file() {
        return Err(backup_source());
    }
    let mut bytes = Vec::new();
    file.take(N as u64 + 1).read_to_end(&mut bytes).map_err(io_error)?;
    bytes.try_into().map_err(|_| backup_source())
}

fn backup_source() -> Anomaly {
    Anomaly::incorrect("rtdb/backup-source", "An initialized local Multi deployment is required")
}

fn read_archive(path: &Path) -> Result<Vec<u8>> {
    let file = File::open(path).map_err(io_error)?;
    if !file.metadata().map_err(io_error)?.is_file() {
        return Err(Anomaly::incorrect("rtdb/invalid-backup", "The portable backup must be a regular file"));
    }
    let mut bytes = Vec::new();
    file.take(PortableBackup::MAX_BYTES as u64 + 1).read_to_end(&mut bytes).map_err(io_error)?;
    Ok(bytes)
}

fn publish_archive(path: &Path, bytes: &[u8], apple_sync: rtdb_storage::AppleSync) -> Result<()> {
    let parent = path.parent().filter(|p| !p.as_os_str().is_empty()).unwrap_or_else(|| Path::new("."));
    let mut temporary = tempfile::NamedTempFile::new_in(parent).map_err(io_error)?;
    temporary.write_all(bytes).map_err(io_error)?;
    rtdb_storage::sync_file(temporary.as_file(), apple_sync).map_err(io_error)?;
    temporary.persist_noclobber(path).map_err(|error| io_error(error.error))?;
    rtdb_storage::sync_directory(parent, apple_sync).map_err(io_error)
}

fn digest_hex(digest: &[u8; 32]) -> String {
    digest.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn arguments_error() -> Anomaly {
    Anomaly::incorrect("rtdb.cli/arguments", "Invalid multi-backup arguments. Use rtdb multi-backup --help")
}

#[cfg(test)]
mod tests {
    use super::*;
    use stream_logkeeper::stream::consensus::{CLUSTER_VERSION_CURRENT, Config, testing::LocalCluster};

    #[test]
    fn bound_backup_commands_export_and_restore_the_same_certified_cut() {
        std::thread::Builder::new().stack_size(32 << 20).spawn(|| {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(4)
                .thread_stack_size(32 << 20)
                .enable_all().build().unwrap()
                .block_on(bound_backup_commands());
        }).unwrap().join().unwrap();
    }

    async fn bound_backup_commands() {
        use rtdb_stream_journal::{Journal as _, StreamJournal, text::{genesis_to_text, stream_to_text}};
        use stream_logkeeper::stream::testing::{Cluster, Options};

        const PRINCIPAL: &str = "urn:logkeeper:client:bound-backup";
        let mut cluster = Cluster::start(Options::new([PRINCIPAL])).await.unwrap();
        let history = StreamJournal::for_cluster(&cluster, PRINCIPAL).unwrap();
        let genesis = cluster.genesis(77);
        let root = history.create(genesis.clone()).await.unwrap();
        let home = tempfile::tempdir().unwrap();
        let binding_path = home.path().join("journal.json");
        fs::write(&binding_path, json!({
            "url": cluster.url(),
            "anchor": cluster.anchor_file(),
            "tls_dir": cluster.credentials_dir(PRINCIPAL),
            "root": stream_to_text(root),
            "root_genesis": genesis_to_text(&genesis),
        }).to_string()).unwrap();
        let binding = crate::config::JournalFile::read(&binding_path).unwrap();
        let (_, retained) = root_stream::connect_binding(&binding).await.unwrap();
        let source = home.path().join("source");
        let successor = home.path().join("successor");
        let archive = home.path().join("backup");
        let incarnation = Uuid::new_v4();
        let successor_incarnation = Uuid::new_v4();
        fs::create_dir(&source).unwrap();
        fs::write(source.join("database-id"), incarnation.as_bytes()).unwrap();
        let (_, marker_lock) = DevelopmentStreamJournal::bound(binding.clone()).open(&source.join("journal")).await.unwrap();
        drop(marker_lock);
        FileKms::create_directory(&source.join("keys")).unwrap();
        let keys = Arc::new(FileKms::open(&source.join("keys"), || SystemClock.now().0).unwrap());
        let stream = retained.bind(BindingKey::Incarnation { incarnation }).await.unwrap();
        let mut database = MultiDatabase::new(
            MultiOptions {
                database: incarnation, stream, node: Ipv4Addr::LOCALHOST.into(),
                lease_micros: WRITER_LEASE_MICROS, drift_micros: CLOCK_DRIFT_MICROS,
            },
            Arc::new(legacy_journal::ContractAsLegacy::bound(history.clone())),
            Arc::new(LocalStore::open(source.join("objects")).unwrap()),
            keys,
            Arc::new(|| SystemClock.now()),
        ).unwrap();
        database.create().await.unwrap();
        let live = BTreeSet::from([IpAddr::V4(Ipv4Addr::LOCALHOST)]);
        assert!(matches!(database.tick(&live).await.unwrap(), Role::Writer(_)));
        database.shutdown_writer().await.unwrap();
        drop(database);
        let head = history.head(stream).await.unwrap();
        assert!(head.0 > 0);
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if history.survivors(stream).await.unwrap().iter().any(|survivor| survivor.cut.end() == head) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        }).await.unwrap();

        let apple_sync = rtdb_storage::AppleSync::Full;
        let export = format!(
            "export --data {} --archive {} --journal {}",
            source.display(), archive.display(), binding_path.display(),
        );
        let exported = MultiBackupOptions::parse(export.split_whitespace().map(str::to_owned))
            .unwrap().run(apple_sync).await.unwrap();
        assert_eq!(history.head(stream).await.unwrap(), head);

        let inclusion = format!(
            "lineage-inclusion --archive {} --application-anchor {} --application-stream {} --position {}",
            archive.display(), cluster.anchor_file().display(), stream_to_text(stream), head.0,
        );
        let inclusion = MultiBackupOptions::parse(inclusion.split_whitespace().map(str::to_owned))
            .unwrap().run(apple_sync).await.unwrap();
        let inclusion: rtdb_stream_journal::HistoryInclusion = serde_json::from_value(inclusion).unwrap();
        assert_eq!(inclusion.verify(history.anchor()).unwrap().at, head);
        assert!(inclusion.cut().same_prefix(&history.cut(stream, head).await.unwrap()));

        let restore = format!(
            "restore --incarnation {successor_incarnation} --data {} --source-data {} --source-journal {} --archive {} --journal {}",
            successor.display(), source.display(), binding_path.display(), archive.display(), binding_path.display(),
        );
        let restored = MultiBackupOptions::parse(restore.split_whitespace().map(str::to_owned))
            .unwrap().run(apple_sync).await.unwrap();
        assert_eq!(restored["manifest_sha256"], exported["manifest_sha256"]);
        assert_eq!(restored["source_lsn"], head.0);
        assert_eq!(restored["source_cut"]["journal"], history.anchor().journal().0.to_string());
        assert_eq!(restored["source_cut"]["stream"], stream_to_text(stream));
        assert_eq!(restored["source_cut"]["through"], head.0);
        assert_eq!(restored["source_cut"]["root"], digest_hex(&history.cut(stream, head).await.unwrap().root()));
        assert_eq!(restored["source_incarnation"], incarnation.to_string());
        assert_eq!(restored["destination_incarnation"], successor_incarnation.to_string());
        let (_, installed_incarnation, _) = stopped_source(&successor, development_journal_marker(&binding)).unwrap();
        assert_eq!(installed_incarnation, successor_incarnation);
        assert_ne!(retained.lookup(&BindingKey::Incarnation { incarnation: successor_incarnation }).await.unwrap(), Some(stream));
        let retried = MultiBackupOptions::parse(restore.split_whitespace().map(str::to_owned))
            .unwrap().run(apple_sync).await.unwrap();
        assert_eq!(retried, restored);
        cluster.shutdown().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn commissioned_backup_exports_without_creating_a_catalog() {
        const PRINCIPAL: &str = "urn:logkeeper:client:commissioned-backup";
        const READER: &str = "urn:logkeeper:client:commissioned-backup-reader";
        let mut keepers = LocalCluster::start_replicated_catalog(&[PRINCIPAL]).await.unwrap();
        let config = keepers.journal_config(64 << 20, 4 << 20);
        let journal = Arc::new(keepers.journal(PRINCIPAL, &config).unwrap());
        journal.finalize_version(CLUSTER_VERSION_CURRENT).await.unwrap();
        let reader_credentials = keepers.credentials(READER).unwrap();
        let configs: Vec<_> = keepers.keepers().keys().map(|id| {
            let mut config = Config::read(&keepers.write_config(*id).unwrap()).unwrap();
            config.readers.push(READER.into());
            config
        }).collect();
        keepers.shutdown().await.unwrap();
        let stop = CancellationToken::new();
        let mut tasks = Vec::new();
        for config in configs {
            let listener = tokio::net::TcpListener::bind(config.listen).await.unwrap();
            tasks.push(tokio::spawn(config.serve(listener, stop.child_token())));
        }
        let reader = keepers.journal(READER, &config).unwrap();
        let home = tempfile::tempdir().unwrap();
        let config_path = home.path().join("journal.json");
        fs::write(&config_path, serde_json::to_vec(&json!({
            "keepers": config.keepers, "catalog": config.catalog, "voters": config.voters,
            "catalog_voters": config.catalog_voters,
            "quota_bytes": config.quota_bytes, "max_record_bytes": config.max_record_bytes,
        })).unwrap()).unwrap();
        let url = format!("{CONSENSUS_SCHEME}{}", config_path.display());
        let connection = || DevelopmentStreamJournal::new(&url, reader_credentials.clone()).unwrap();
        let data = home.path().join("source");
        fs::create_dir(&data).unwrap();
        let incarnation = Uuid::new_v4();
        fs::write(data.join("database-id"), incarnation.as_bytes()).unwrap();
        fs::write(data.join("journal"), Sha256::digest(url.as_bytes())).unwrap();
        let vault = data.join("keys");
        FileKms::create_directory(&vault).unwrap();
        let keys = Arc::new(FileKms::open(&vault, || SystemClock.now().0).unwrap());
        let store = Arc::new(LocalStore::open(data.join("objects")).unwrap());
        let scope = ActivationScope::for_cell(Uuid::new_v4(), DEVELOPMENT_DATABASE, Some(Uuid::new_v4())).unwrap();
        let database = MultiDatabase::new(
            MultiOptions {
                database: incarnation, stream: rtdb_db::legacy_stream(incarnation), node: Ipv4Addr::LOCALHOST.into(),
                lease_micros: WRITER_LEASE_MICROS, drift_micros: CLOCK_DRIFT_MICROS,
            },
            journal.clone(), store, keys.clone(), Arc::new(|| SystemClock.now()),
        ).unwrap().with_immutable_journal().with_activation_scope(scope).unwrap();
        let stream = database.journal_stream();
        let catalog = StreamId(catalog::identity(b"catalog", incarnation, "").as_u128());
        let mut options = LocalBackupOptions {
            operation: Operation::Export,
            data,
            archive: Some(home.path().join("cut")),
            journal: None,
            journal_binding: None,
            immutable_streams: true,
            activation_scope: Some(scope),
            hold_operation: None,
        };
        assert!(reader.create_immutable(stream).await.is_err());
        assert_eq!(options.export_immutable(connection(), rtdb_storage::AppleSync::Full).await.unwrap_err().code, "rtdb/backup-source");
        assert_eq!(journal.head(stream).await, Err(JournalError::NotFound));
        assert!(!options.archive_path().unwrap().exists());

        database.create().await.unwrap();
        let head = journal.head(stream).await.unwrap();
        options.activation_scope = Some(ActivationScope::new(Uuid::new_v4(), DEVELOPMENT_DATABASE).unwrap());
        assert_eq!(options.export_immutable(connection(), rtdb_storage::AppleSync::Full).await.unwrap_err().code, "rtdb/activation-scope");
        assert!(!options.archive_path().unwrap().exists());

        options.activation_scope = Some(scope);
        options.export_immutable(connection(), rtdb_storage::AppleSync::Full).await.unwrap();
        let backup = PortableBackup::verify(&fs::read(options.archive_path().unwrap()).unwrap(), keys).await.unwrap();
        assert_eq!(backup.source_basis().incarnation(), *incarnation.as_bytes());
        assert_eq!(backup.source_lsn(), head);
        assert_eq!(journal.head(stream).await.unwrap(), head);
        assert_eq!(journal.head(catalog).await, Err(JournalError::NotFound));
        assert!(!options.data.join("catalog").exists());
        stop.cancel();
        for task in tasks {
            task.await.unwrap().unwrap();
        }
    }
}
