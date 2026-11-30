use super::*;

#[derive(Clone, Debug)]
pub(super) struct Export {
    archive: PathBuf,
    root_proof: Option<PathBuf>,
    incarnation: Uuid,
    scope: ActivationScope,
    source: PathBuf,
    key_vault: PathBuf,
    objects: rtdb_s3::S3Config,
}

impl Export {
    pub(super) fn parse(mut fields: BTreeMap<String, String>) -> Result<Self> {
        let archive = backup_field(&mut fields, "--archive")?.into();
        let root_proof = fields.remove("--root-proof").map(PathBuf::from);
        let incarnation = backup_uuid(&backup_field(&mut fields, "--incarnation")?)?;
        let authority = backup_uuid(&backup_field(&mut fields, "--authority-id")?)?;
        let cell = fields
            .remove("--cell-id")
            .as_deref()
            .map(backup_uuid)
            .transpose()?;
        let source = PathBuf::from(backup_field(&mut fields, "--journal")?);
        let name = fields.remove("--database").unwrap_or_else(|| DEVELOPMENT_DATABASE.to_owned());
        let key_vault = PathBuf::from(backup_field(&mut fields, "--key-vault")?);
        let objects = hosted_s3(&mut fields)?;
        let scope = ActivationScope::for_cell(authority, &name, cell)?;
        if !fields.is_empty() || root_proof.as_ref() == Some(&archive) {
            return Err(arguments_error());
        }
        Ok(Self {
            archive,
            root_proof,
            incarnation,
            scope,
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
        let keys = Arc::new(FileKms::open(&self.key_vault, || SystemClock.now().0)?);
        let io = IoRegion::new();
        let backup = async {
            let root = rtdb_storage::ObjectKey::new("multi")?;
            let store = self.objects.open(&root, &BTreeMap::new(), Arc::clone(&io)).await?;
            let open = |stream, journal: Arc<dyn legacy_journal::Journal>| {
                MultiDatabase::new(
                    MultiOptions {
                        database: self.incarnation, stream, node: Ipv4Addr::LOCALHOST.into(),
                        lease_micros: WRITER_LEASE_MICROS, drift_micros: CLOCK_DRIFT_MICROS,
                    },
                    journal, store, keys, Arc::new(|| SystemClock.now()),
                )?
                .with_activation_scope(self.scope)
                .map(|db| db.with_manifest_budget(MemoryBudget::new(PortableBackup::MAX_BYTES)))
            };
            let binding = crate::config::JournalFile::read(&self.source)?;
            let (history, root) = root_stream::connect_reader_binding(&binding).await?;
            let key = BindingKey::Incarnation { incarnation: self.incarnation };
            let stream = root.lookup(&key).await?.ok_or_else(backup_source)?;
            let journal = Arc::new(legacy_journal::ContractAsLegacy::bound((*history).clone()));
            let head = journal.head(stream).await.map_err(|error| {
                Anomaly::new(AnomalyCategory::Unavailable, "rtdb/journal-unavailable", error.to_string())
            })?;
            if head.0 == 0 {
                return Err(backup_source());
            }
            let mut database = open(stream, journal)?.with_history_journal(Arc::clone(&history));
            database.check_activation_scope(head).await?;
            let backup = database.portable_backup_with_history(&history).await?;
            if let Some(path) = &self.root_proof {
                let exists = path.try_exists().map_err(io_error)?;
                let proof: root_stream::BindingProof = if exists {
                    super::held_objects::read_receipt(path, root_stream::BindingProof::MAX_BYTES as u64)?
                } else {
                    root.prove_binding(&history, &key).await?
                };
                if proof.verify(&binding, &key)? != stream { return Err(backup_source()); }
                if !exists {
                    let bytes = serde_json::to_vec(&proof).map_err(|error| {
                        Anomaly::fault("rtdb/root-binding-proof", error.to_string())
                    })?;
                    if bytes.len() > root_stream::BindingProof::MAX_BYTES { return Err(backup_source()); }
                    publish_archive(path, &bytes, apple_sync)?;
                }
            }
            Ok(backup)
        }.await;
        io.close_and_wait().await;
        export_archive(&self.archive, backup?, apple_sync)
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use rtdb_stream_journal::{Journal as _, StreamJournal, text::{genesis_to_text, stream_to_text}};
    use rtdb_stream_journal::testing::{Cluster, Config, Options, genesis};

    #[test]
    fn signed_hosted_export_uses_one_root_binding() {
        let invocation = || {
            BTreeMap::from([
                ("--archive".into(), "/tmp/backup".into()),
                ("--incarnation".into(), Uuid::new_v4().to_string()),
                ("--authority-id".into(), Uuid::new_v4().to_string()),
                ("--journal".into(), "/tmp/journal.json".into()),
                ("--key-vault".into(), "/tmp/keys".into()),
                ("--bucket".into(), "backup-test".into()),
            ])
        };
        let backup = Export::parse(invocation()).unwrap();
        assert_eq!(backup.source, Path::new("/tmp/journal.json"));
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
        let mut keepers = Cluster::start(Options::new([WRITER, READER])).await.unwrap();
        let journal = Arc::new(StreamJournal::for_cluster(&keepers, WRITER).unwrap());
        let genesis = genesis(&keepers, 27);
        let root_id = journal.create(genesis.clone()).await.unwrap();
        let bindings = RootStream::connect(journal.clone(), root_id, genesis.clone()).await.unwrap();
        let home = tempfile::tempdir().unwrap();
        let vault = home.path().join("keys");
        FileKms::create_directory(&vault).unwrap();
        let keys = Arc::new(FileKms::open(&vault, || SystemClock.now().0).unwrap());
        let (authority, cell, incarnation) = (Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4());
        let name = "hosted-records";
        let scope = ActivationScope::for_cell(authority, name, Some(cell)).unwrap();
        let node = Ipv4Addr::LOCALHOST.into();
        let stream = bindings.bind(BindingKey::Incarnation { incarnation }).await.unwrap();
        let mut database = MultiDatabase::new(MultiOptions {
            database: incarnation, stream, node, lease_micros: WRITER_LEASE_MICROS, drift_micros: CLOCK_DRIFT_MICROS,
        }, Arc::new(legacy_journal::ContractAsLegacy::bound((*journal).clone())), store, keys.clone(), Arc::new(|| SystemClock.now())).unwrap()
            .with_history_journal(journal.clone()).with_activation_scope(scope).unwrap();
        database.create().await.unwrap();
        assert!(matches!(database.tick(&BTreeSet::from([node])).await.unwrap(), Role::Writer(_)));
        let attachment = database.write_file(b"hosted source attachment").await.unwrap();
        database.checkpoint(vec![attachment]).await.unwrap();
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
            "root": stream_to_text(root_id), "root_genesis": genesis_to_text(&genesis),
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
            "--cell-id".into(), cell.to_string(),
            "--journal".into(), journal_config.display().to_string(),
            "--key-vault".into(), vault.display().to_string(),
            "--bucket".into(), bucket.clone(),
            "--region".into(), "us-east-1".into(),
            "--s3-endpoint".into(), endpoint.clone(),
        ].into_iter()).unwrap();
        let sync = rtdb_storage::AppleSync::Full;
        assert_eq!(command(Uuid::new_v4(), name).run(sync).await.unwrap_err().code, "rtdb/activation-scope");
        assert_eq!(command(authority, "another-database").run(sync).await.unwrap_err().code, "rtdb/activation-scope");
        assert!(!archive.exists());
        let report = command(authority, name).run(sync).await.unwrap();
        let original = PortableBackup::verify_history_for(
            &fs::read(&archive).unwrap(), incarnation, ApplicationStream { stream, anchor: journal.anchor() }, keys,
        ).await.unwrap();
        assert_eq!(report["manifest_sha256"], digest_hex(&original.manifest_sha256()));
        assert_eq!(original.cut().end(), head);
        assert_eq!(original.into_backup().source_basis().incarnation(), *incarnation.as_bytes());
        assert_eq!(journal.head(stream).await.unwrap(), head);
        assert_eq!(command(authority, name).run(sync).await.unwrap_err().code, "rtdb/backup-exists");
        stop.cancel();
        for task in tasks {
            task.await.unwrap().unwrap();
        }
    }
}
