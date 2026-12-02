use rtdb_stream_journal::Journal as _;

use super::*;
use crate::multi::activation::ActivationAuthority;

#[derive(Clone, Debug)]
pub(super) struct Export {
    archive: PathBuf,
    authority_journal: PathBuf,
    incarnation: Uuid,
    authority: Uuid,
    name: String,
    cell: Uuid,
    source: PathBuf,
    key_vault: PathBuf,
    objects: rtdb_s3::S3Config,
}

impl Export {
    pub(super) fn parse(mut fields: BTreeMap<String, String>) -> Result<Self> {
        let archive = backup_field(&mut fields, "--archive")?.into();
        let authority_journal = backup_field(&mut fields, "--authority-journal")?.into();
        let incarnation = backup_uuid(&backup_field(&mut fields, "--incarnation")?)?;
        let authority = backup_uuid(&backup_field(&mut fields, "--authority-id")?)?;
        let cell = backup_uuid(&backup_field(&mut fields, "--cell-id")?)?;
        let source = PathBuf::from(backup_field(&mut fields, "--journal")?);
        let name = fields.remove("--database").unwrap_or_else(|| DEVELOPMENT_DATABASE.to_owned());
        let key_vault = PathBuf::from(backup_field(&mut fields, "--key-vault")?);
        let objects = hosted_s3(&mut fields)?;
        ActivationScope::for_cell(authority, &name, Some(cell))?;
        if !fields.is_empty() {
            return Err(arguments_error());
        }
        Ok(Self {
            archive,
            authority_journal,
            incarnation,
            authority,
            name,
            cell,
            source,
            key_vault,
            objects,
        })
    }

    pub(super) async fn run(self, apple_sync: rtdb_storage::AppleSync) -> Result<Value> {
        if self.archive.try_exists().map_err(io_error)? {
            return Err(Anomaly::new(
                AnomalyCategory::Conflict,
                "rtdb/backup-exists",
                "The portable backup path is already occupied",
            ));
        }
        let binding = crate::config::JournalFile::read(&self.source)?;
        let authority = ActivationAuthority::connect_profile_reader(&self.authority_journal, self.authority)?;
        let source = super::staged::BoundSource { journal: binding, cell: self.cell, objects: self.objects };
        let backup = Box::pin(export_hosted(&authority, &source, &self.name, self.incarnation, &self.key_vault)).await?;
        export_archive(&self.archive, backup, apple_sync)
    }
}

pub(super) async fn export_hosted(
    authority: &ActivationAuthority, source: &super::staged::BoundSource, name: &str, incarnation: Uuid, key_vault: &Path,
) -> Result<PortableBackup> {
    let keys = Arc::new(FileKms::open(key_vault, || SystemClock.now().0)?);
    let scope = ActivationScope::for_cell(authority.identity(), name, Some(source.cell))?;
    let io = IoRegion::new();
    let backup = async {
        let root = rtdb_storage::ObjectKey::new("multi")?;
        let store = source.objects.open(&root, &BTreeMap::new(), Arc::clone(&io)).await?;
        let selected = authority.commissioned_hosted_application(name, incarnation, source.cell, &source.journal.anchor).await?;
        let history = root_stream::connect_journal(&source.journal)?;
        let head = history.head(selected.stream).await.map_err(|error| {
            Anomaly::new(AnomalyCategory::Unavailable, "rtdb/journal-unavailable", error.to_string())
        })?;
        if head < selected.minimum_head { return Err(backup_source()); }
        let mut database = MultiDatabase::new(
            MultiOptions {
                database: incarnation, stream: selected.stream, node: Ipv4Addr::LOCALHOST.into(),
                lease_micros: WRITER_LEASE_MICROS, drift_micros: CLOCK_DRIFT_MICROS,
            },
            history.clone(), store, keys, Arc::new(|| SystemClock.now()),
        )?
        .with_activation_scope(scope)?
        .with_manifest_budget(MemoryBudget::new(PortableBackup::MAX_BYTES))
        .with_history_journal(history);
        database.check_activation_scope(head).await?;
        if selected.portable_pages {
            let history = authority.history_id(name, selected.binding).await?;
            database = database.with_portable_pages(history, rtdb_crypt::tokens::PORTABLE_PAGE_LIFETIME)?;
        }
        database.portable_backup().await
    }.await;
    io.close_and_wait().await;
    backup
}

#[cfg(all(test, unix))]
mod tests {
    use crate::multi::activation::Binding;
    use super::*;
    use rtdb_crypt::{Kms, tokens::{PORTABLE_PAGE_LIFETIME, PageKeyId, PageToken}};
    use rtdb_stream_journal::{Journal as _, StreamJournal, text::{genesis_to_text, stream_to_text}};
    use rtdb_stream_journal::testing::{Cluster, Config, Options, genesis};

    #[test]
    fn signed_hosted_export_requires_independent_activation_binding() {
        let invocation = || {
            BTreeMap::from([
                ("--archive".into(), "/tmp/backup".into()),
                ("--incarnation".into(), Uuid::new_v4().to_string()),
                ("--authority-id".into(), Uuid::new_v4().to_string()),
                ("--authority-journal".into(), "/tmp/activation.json".into()),
                ("--cell-id".into(), Uuid::new_v4().to_string()),
                ("--journal".into(), "/tmp/journal.json".into()),
                ("--key-vault".into(), "/tmp/keys".into()),
                ("--bucket".into(), "backup-test".into()),
            ])
        };
        let backup = Export::parse(invocation()).unwrap();
        assert_eq!(backup.source, Path::new("/tmp/journal.json"));
        assert_eq!(backup.authority_journal, Path::new("/tmp/activation.json"));
        let mut missing = invocation();
        missing.remove("--authority-journal");
        assert!(Export::parse(missing).is_err());
        let mut ambiguous = invocation();
        ambiguous.insert("--journal-url".into(), "logkeeper-consensus:///tmp/old".into());
        assert!(Export::parse(ambiguous).is_err());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "requires a disposable S3-compatible loopback bucket"]
    async fn hosted_export_reads_the_commissioned_cut_with_a_read_only_principal() {
        let endpoint = std::env::var("RTDB_BACKUP_HOLD_TEST_ENDPOINT").unwrap();
        assert_eq!(url::Url::parse(&endpoint).unwrap().host_str(), Some("127.0.0.1"));
        let bucket = std::env::var("RTDB_BACKUP_HOLD_TEST_BUCKET").unwrap();
        assert!(bucket.starts_with("rtdb-backup-hold-test-"));
        let mut config = rtdb_s3::S3Config::new(&bucket);
        config.endpoint = Some(endpoint.clone());
        config.region = Some("us-east-1".into());
        let root = rtdb_storage::ObjectKey::new("multi").unwrap();
        let io = IoRegion::new();
        let store = config.open(&root, &BTreeMap::new(), io.clone()).await.unwrap();

        const WRITER: &str = "urn:logkeeper:client:hosted-export-writer";
        const READER: &str = "urn:logkeeper:client:hosted-export-reader";
        const CONTROL: &str = "urn:logkeeper:client:hosted-export-control";
        let mut keepers = Cluster::start(Options::new([WRITER, READER])).await.unwrap();
        let journal = Arc::new(StreamJournal::for_cluster(&keepers, WRITER).unwrap());
        let root_genesis = genesis(&keepers, 27);
        let home = tempfile::tempdir().unwrap();
        let control = Cluster::start(Options::new([CONTROL])).await.unwrap();
        let control_writer = StreamJournal::for_cluster(&control, CONTROL).unwrap();
        let control_root = control_writer.namespace_genesis().await.unwrap();
        control_writer.create(control_root.clone()).await.unwrap();
        let control_journal = home.path().join("control.json");
        fs::write(&control_journal, json!({
            "url": control.url(), "anchor": control.anchor_file(),
            "tls_dir": control.credentials_dir(CONTROL),
            "root": stream_to_text(control_root.stream_id()), "root_genesis": genesis_to_text(&control_root),
        }).to_string()).unwrap();
        let control_binding = crate::config::JournalFile::read(&control_journal).unwrap();
        let authority_journal = home.path().join("activation.json");
        fs::write(&authority_journal, json!({"shards": [control_journal]}).to_string()).unwrap();
        let vault = home.path().join("keys");
        FileKms::create_directory(&vault).unwrap();
        let keys = Arc::new(FileKms::open(&vault, || SystemClock.now().0).unwrap());
        let (authority, _) = ActivationAuthority::profile_identity(&authority_journal).unwrap();
        let (cell, deployment) = (Uuid::new_v4(), Uuid::new_v4());
        let name = "hosted-records";
        let scope = ActivationScope::for_cell(authority, name, Some(cell)).unwrap();
        let node = Ipv4Addr::LOCALHOST.into();
        let (commissioner, source_genesis) = ActivationAuthority::prepare_hosted_fixture(
            &control_binding, authority, name, deployment, cell, &journal,
        ).await.unwrap();
        let stream = source_genesis.stream_id();
        let incarnation = Uuid::from_u128(stream.0);
        let mut database = MultiDatabase::new(MultiOptions {
            database: incarnation, stream, node, lease_micros: WRITER_LEASE_MICROS, drift_micros: CLOCK_DRIFT_MICROS,
        }, journal.clone(), store, keys.clone(), Arc::new(|| SystemClock.now())).unwrap()
            .with_history_journal(journal.clone()).with_activation_scope(scope).unwrap()
            .with_stream_genesis(source_genesis).unwrap();
        database.create().await.unwrap();
        let binding = Binding { incarnation, revision: 1 };
        commissioner.commission_bound_application(name, binding, &journal).await.unwrap();
        commissioner.enable_portable_pages(name, binding).await.unwrap();
        let history = commissioner.history_id(name, binding).await.unwrap();
        database = database.with_portable_pages(history, PORTABLE_PAGE_LIFETIME).unwrap();
        assert!(matches!(database.tick(&BTreeSet::from([node])).await.unwrap(), Role::Writer(_)));
        let attachment = database.write_file(b"hosted source attachment").await.unwrap();
        database.checkpoint(vec![attachment]).await.unwrap();
        let page = PageToken {
            basis: rtdb_types::rtdb_v1::Basis::new(*incarnation.as_bytes(), 0),
            clock: SystemClock.now(), offset: 2, request: [5; 32],
        };
        let cursor = database.token_authority().seal_page(&page).await.unwrap();
        database.shutdown_writer().await.unwrap();
        let stream = database.journal_stream();
        let head = journal.head(stream).await.unwrap();
        drop(database);
        io.close_and_wait().await;

        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if journal.survivors(stream).await.unwrap().iter().any(|survivor| survivor.end() == head) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        }).await.unwrap();
        keepers.credentials(READER).unwrap();
        let journal_config = home.path().join("journal.json");
        fs::write(&journal_config, json!({
            "url": keepers.url(), "anchor": keepers.anchor_file(),
            "tls_dir": keepers.credentials_dir(READER),
            "root": stream_to_text(root_genesis.stream_id()), "root_genesis": genesis_to_text(&root_genesis),
        }).to_string()).unwrap();
        let configs = keepers.keepers().into_iter().map(|id| {
            let mut config = Config::read(&keepers.config_file(id).unwrap()).unwrap();
            config.writers.retain(|principal| principal != READER);
            config.metrics_listen = None;
            config
        }).collect::<Vec<_>>();
        keepers.shutdown().await.unwrap();
        let stop = CancellationToken::new();
        let mut tasks = Vec::new();
        for config in configs {
            let listener = tokio::net::TcpListener::bind(config.listen).await.unwrap();
            tasks.push(tokio::spawn(config.serve(listener, stop.child_token())));
        }
        let archive = home.path().join("archive");
        let command = |authority: Uuid, name: &str| MultiBackupOptions::parse([
            "export-hosted".to_owned(),
            "--archive".into(), archive.display().to_string(),
            "--incarnation".into(), incarnation.to_string(),
            "--database".into(), name.to_owned(),
            "--authority-id".into(), authority.to_string(),
            "--authority-journal".into(), authority_journal.display().to_string(),
            "--cell-id".into(), cell.to_string(),
            "--journal".into(), journal_config.display().to_string(),
            "--key-vault".into(), vault.display().to_string(),
            "--bucket".into(), bucket.clone(),
            "--region".into(), "us-east-1".into(),
            "--s3-endpoint".into(), endpoint.clone(),
        ].into_iter()).unwrap();
        let sync = rtdb_storage::AppleSync::Full;
        assert!(command(Uuid::new_v4(), name).run(sync).await.is_err());
        assert!(command(authority, "another-database").run(sync).await.is_err());
        assert!(!archive.exists());
        let report = command(authority, name).run(sync).await.unwrap();
        let original = PortableBackup::verify_history_for(
            &fs::read(&archive).unwrap(), incarnation, ApplicationStream { stream, anchor: journal.anchor() }, keys.clone(),
        ).await.unwrap();
        assert_eq!(report["manifest_sha256"], digest_hex(&original.manifest_sha256()));
        assert_eq!(original.cut().end(), head);
        let original = original.into_backup();
        assert_eq!(original.source_basis().incarnation(), *incarnation.as_bytes());
        assert_eq!(journal.head(stream).await.unwrap(), head);
        assert_eq!(command(authority, name).run(sync).await.unwrap_err().code, "rtdb/backup-exists");
        stop.cancel();
        for task in tasks {
            task.await.unwrap().unwrap();
        }
        let custody = rtdb_store::StoredPageKeys::custody_generation(Uuid::new_v4());
        keys.create(custody).await.unwrap();
        let now = SystemClock.now();
        let transferred = original.transfer_archived_page_keys(
            keys.as_ref(), custody, history.uuid(), now, rtdb_types::Timestamp(i64::MAX),
        ).await.unwrap().unwrap();
        let id = PageKeyId::from_token(&cursor).unwrap();
        let captured = transferred.iter().find(|key| key.id() == id).unwrap();
        let opened = captured.open(keys.as_ref(), id, now).await.unwrap();
        assert_eq!(opened.open(&cursor, None, now).unwrap().page, page);
    }
}
