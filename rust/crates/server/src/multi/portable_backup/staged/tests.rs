use std::{io::Write as _, os::unix::fs::OpenOptionsExt as _, path::Path};

use ring::{rand::SystemRandom, signature::{Ed25519KeyPair, KeyPair}};
use rtdb_stream_journal::{Journal as _, StreamJournal, text::{genesis_to_text, stream_to_text}};
use rtdb_stream_journal::testing::{Cluster, Options, genesis};

use super::*;

const PRINCIPAL: &str = "urn:logkeeper:client:signed-hosted-stage";
const DATABASE: &str = "xtdb";

async fn bound_journal(cluster: &Cluster, path: &Path) -> (Arc<StreamJournal>, Arc<root_stream::RootStream>) {
    let journal = Arc::new(StreamJournal::for_cluster(cluster, PRINCIPAL).unwrap());
    let genesis = genesis(cluster, 9);
    let root = journal.create(genesis.clone()).await.unwrap();
    fs::write(path, json!({
        "url": cluster.url(),
        "anchor": cluster.anchor_file(),
        "tls_dir": cluster.credentials_dir(PRINCIPAL),
        "root": stream_to_text(root),
        "root_genesis": genesis_to_text(&genesis),
    }).to_string()).unwrap();
    let bindings = root_stream::RootStream::connect(journal.clone(), root, genesis).await.unwrap();
    (journal, bindings)
}

fn s3_api(endpoint: &str, bucket: &str, operation: &str, arguments: &[&str]) -> Vec<u8> {
    let response = std::process::Command::new("aws")
        .args(["--no-cli-pager", "--endpoint-url", endpoint, "--region", "us-east-1", "--output", "json",
            "s3api", operation, "--bucket", bucket])
        .args(arguments).output().unwrap();
    assert!(response.status.success(), "{operation}: {}", String::from_utf8_lossy(&response.stderr));
    response.stdout
}

fn locked_bucket(endpoint: &str) -> rtdb_s3::S3Config {
    let bucket = format!("rtdb-backup-hold-test-stage-{}", Uuid::new_v4().simple());
    s3_api(endpoint, &bucket, "create-bucket", &["--object-lock-enabled-for-bucket"]);
    let mut config = rtdb_s3::S3Config::new(bucket);
    config.endpoint = Some(endpoint.to_owned());
    config.region = Some("us-east-1".into());
    config
}

#[test]
#[ignore = "requires a disposable loopback S3 service with Object Lock and the AWS CLI"]
fn signed_hosted_stage_replays_the_same_package_after_source_retirement() {
    std::thread::Builder::new().stack_size(32 << 20).spawn(|| {
        tokio::runtime::Builder::new_multi_thread().worker_threads(4)
            .thread_stack_size(32 << 20).enable_all().build().unwrap()
            .block_on(stage_round_trip());
    }).unwrap().join().unwrap();
}

async fn stage_round_trip() {
    let endpoint = std::env::var("RTDB_BACKUP_HOLD_TEST_ENDPOINT").unwrap();
    assert_eq!(url::Url::parse(&endpoint).unwrap().host_str(), Some("127.0.0.1"));
    let source_objects = locked_bucket(&endpoint);
    let destination_objects = locked_bucket(&endpoint);
    let files = tempfile::tempdir().unwrap();
    let source_vault = files.path().join("source-keys");
    let destination_vault = files.path().join("destination-keys");
    FileKms::create_directory(&source_vault).unwrap();
    FileKms::create_directory(&destination_vault).unwrap();
    let source_file = files.path().join("source-journal.json");
    let destination_file = files.path().join("destination-journal.json");

    let control = activation::testing::Control::start().await;
    let identity = Uuid::new_v4();
    let authority = activation::testing::connected(
        activation::testing::fast(control.authority(identity).await), [21; 32],
    );
    let source_cell = Uuid::new_v4();
    let destination_cell = Uuid::new_v4();
    let predecessor = authority.bootstrap(DATABASE, Uuid::new_v4()).await.unwrap();

    let mut source_cluster = Cluster::start(Options::new([PRINCIPAL])).await.unwrap();
    let mut destination_cluster = Cluster::start(Options::new([PRINCIPAL])).await.unwrap();
    let (source, source_bindings) = bound_journal(&source_cluster, &source_file).await;
    let (destination, destination_bindings) = bound_journal(&destination_cluster, &destination_file).await;
    let source_stream = source_bindings.bind(BindingKey::Incarnation { incarnation: predecessor.incarnation }).await.unwrap();
    let scope = ActivationScope::for_cell(identity, DATABASE, Some(source_cell)).unwrap();
    let providers = IoRegion::new();
    let prefix = rtdb_storage::ObjectKey::new("multi").unwrap();
    let store = source_objects.open(&prefix, &BTreeMap::new(), Arc::clone(&providers)).await.unwrap();
    let keys = Arc::new(FileKms::open(&source_vault, || SystemClock.now().0).unwrap());
    let mut database = MultiDatabase::new(
        MultiOptions {
            database: predecessor.incarnation, stream: source_stream, node: Ipv4Addr::LOCALHOST.into(),
            lease_micros: WRITER_LEASE_MICROS, drift_micros: CLOCK_DRIFT_MICROS,
        },
        Arc::new(legacy_journal::ContractAsLegacy::bound((*source).clone())),
        store, keys, Arc::new(|| SystemClock.now()),
    ).unwrap().with_history_journal(source.clone()).with_activation_scope(scope).unwrap();
    database.create().await.unwrap();
    acquire_writer(&mut database).await.unwrap();
    database.shutdown_writer().await.unwrap();
    drop(database);
    providers.close_and_wait().await;

    let through = source.head(source_stream).await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if source.survivors(source_stream).await.unwrap().iter().any(|survivor| survivor.end() == through) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }).await.unwrap();

    let operation = Operation { predecessor, operation_id: Uuid::new_v4() };
    let Status::Pending { candidate, .. } = authority.begin_recovery(DATABASE, activation::recovery::Intent {
        operation, destination_cell: Some(destination_cell), loss_policy: LossPolicy::AcceptUnknownTail,
    }, None).await.unwrap() else { panic!("expected a pending recovery") };
    authority.freeze_recovery(DATABASE, operation).await.unwrap();
    let options = || Stage::parse(BTreeMap::from([
        ("--database".into(), DATABASE.into()),
        ("--operation-id".into(), operation.operation_id.to_string()),
        ("--expected-incarnation".into(), predecessor.incarnation.to_string()),
        ("--expected-revision".into(), predecessor.revision.to_string()),
        ("--source-key-vault".into(), source_vault.display().to_string()),
        ("--source-journal".into(), source_file.display().to_string()),
        ("--source-cell-id".into(), source_cell.to_string()),
        ("--source-bucket".into(), source_objects.bucket.clone()),
        ("--source-region".into(), "us-east-1".into()),
        ("--source-s3-endpoint".into(), endpoint.clone()),
        ("--journal".into(), destination_file.display().to_string()),
        ("--key-vault".into(), destination_vault.display().to_string()),
        ("--bucket".into(), destination_objects.bucket.clone()),
        ("--region".into(), "us-east-1".into()),
        ("--s3-endpoint".into(), endpoint.clone()),
    ])).unwrap();

    let installed = options().run_with_authority(&authority).await.unwrap();
    assert_eq!(installed["source_lsn"], through.0);
    assert_eq!(installed["destination_incarnation"], candidate.to_string());
    let target = destination_bindings.lookup(&BindingKey::Incarnation { incarnation: candidate }).await.unwrap().unwrap();
    let destination_head = destination.head(target).await.unwrap();

    let sealed = source.archive(source_stream, through).await.unwrap().cut();
    source.delete(source_stream).await.unwrap();
    assert_eq!(source.head(source_stream).await, Err(rtdb_stream_journal::JournalError::Deleted));
    let retried = options().run_with_authority(&authority).await.unwrap();
    assert_eq!(retried, installed);
    assert_eq!(destination.head(target).await.unwrap(), destination_head);
    fs::remove_dir_all(&source_vault).unwrap();

    let stage_receipt = files.path().join("stage-receipt.json");
    fs::write(&stage_receipt, serde_json::to_vec(&installed).unwrap()).unwrap();
    let evidence = BTreeMap::from([
        ("--database".into(), DATABASE.into()),
        ("--incarnation".into(), candidate.to_string()),
        ("--authority-id".into(), identity.to_string()),
        ("--cell-id".into(), destination_cell.to_string()),
        ("--journal".into(), destination_file.display().to_string()),
        ("--key-vault".into(), destination_vault.display().to_string()),
        ("--bucket".into(), destination_objects.bucket.clone()),
        ("--region".into(), "us-east-1".into()),
        ("--s3-endpoint".into(), endpoint.clone()),
        ("--stage-receipt".into(), stage_receipt.display().to_string()),
    ]);
    let acquire = || super::super::held_objects::Acquirer::parse(evidence.clone()).unwrap();
    let observed = acquire().run_with_authority(&authority).await.unwrap();
    assert_eq!(acquire().run_with_authority(&authority).await.unwrap(), observed);
    assert_eq!(observed["archive_sha256"], installed["manifest_sha256"]);
    assert_eq!(observed["object_holds_verified"], true);
    assert_eq!(observed["hold"]["id"], operation.operation_id.to_string());
    let held: super::super::lineage::HeldLineage = serde_json::from_value(observed["lineage"].clone()).unwrap();

    let readback = files.path().join("readback.json");
    fs::write(&readback, serde_json::to_vec(&observed).unwrap()).unwrap();
    let signing_key = files.path().join("attester.pkcs8");
    let generated = Ed25519KeyPair::generate_pkcs8(&SystemRandom::new()).unwrap();
    fs::OpenOptions::new().write(true).create_new(true).mode(0o600).open(&signing_key).unwrap()
        .write_all(generated.as_ref()).unwrap();
    let mut evidence = evidence;
    evidence.insert("--readback".into(), readback.display().to_string());
    evidence.insert("--attestation-signing-key".into(), signing_key.display().to_string());
    let attestation = super::super::held_objects::Attester::parse(evidence).unwrap()
        .run_with_authority(&authority).await.unwrap();
    assert_eq!(attestation["evidence"]["signed_source"]["stream"], stream_to_text(source_stream));
    assert_eq!(attestation["evidence"]["signed_installation_anchor"]["stream"], stream_to_text(target));
    assert_eq!(attestation["evidence"]["hold"]["id"], operation.operation_id.to_string());
    assert_eq!(attestation["signature"].as_array().unwrap().len(), 64);
    let attestation: activation::operator::attestation::Attestation = serde_json::from_value(attestation).unwrap();
    let (_, key_hold) = attestation.held_key().unwrap();
    assert_eq!(serde_json::to_value(key_hold).unwrap(), installed["key_hold"]);

    let manifest = activation::operator::hex_digest(installed["manifest_sha256"].as_str().unwrap().to_owned()).unwrap();
    let signer = Ed25519KeyPair::from_pkcs8(generated.as_ref()).unwrap();
    let verified = activation::testing::verify_hosted_installation(
        &attestation, manifest, signer.public_key().as_ref().try_into().unwrap(),
    ).unwrap();
    authority.record_recovery_installation(DATABASE, operation, verified).await.unwrap();

    let inclusion = || super::super::lineage::HeldInclusion::parse(BTreeMap::from([
        ("--database".into(), DATABASE.into()),
        ("--authority-id".into(), identity.to_string()),
        ("--authority-journal".into(), files.path().join("control.json").display().to_string()),
        ("--expected-incarnation".into(), predecessor.incarnation.to_string()),
        ("--expected-revision".into(), predecessor.revision.to_string()),
        ("--application-anchor".into(), source_cluster.anchor_file().display().to_string()),
        ("--application-stream".into(), stream_to_text(source_stream)),
        ("--position".into(), through.0.to_string()),
        ("--bucket".into(), destination_objects.bucket.clone()),
        ("--region".into(), "us-east-1".into()),
        ("--s3-endpoint".into(), endpoint.clone()),
    ])).unwrap();
    assert_eq!(
        inclusion().run_with_authority(&authority).await.unwrap_err().code,
        "rtdb/held-lineage-proof-unavailable",
    );
    let Status::Published { binding, .. } = authority.publish_recovery(DATABASE, operation).await.unwrap()
    else { panic!("expected the destination to publish") };
    assert_eq!(binding.incarnation, candidate);
    let proof = inclusion().run_with_authority(&authority).await.unwrap();
    let signed: rtdb_stream_journal::HistoryInclusion = serde_json::from_value(proof.clone()).unwrap();
    assert!(signed.cut().same_prefix(&sealed));
    assert_eq!(signed.verify(source.anchor()).unwrap().at, through);

    let tampered = files.path().join("tampered-lineage");
    fs::write(&tampered, b"changed lineage").unwrap();
    let replacement: Value = serde_json::from_slice(&s3_api(
        &endpoint, &destination_objects.bucket, "put-object",
        &["--key", &held.version.key, "--body", tampered.to_str().unwrap()],
    )).unwrap();
    let replacement = replacement["VersionId"].as_str().unwrap();
    assert_ne!(replacement, held.version.version.as_str());
    assert_eq!(inclusion().run_with_authority(&authority).await.unwrap(), proof);
    s3_api(&endpoint, &destination_objects.bucket, "delete-object",
        &["--key", &held.version.key, "--version-id", replacement]);

    let inventory = destination_objects.versioned_inventory(&prefix, &BTreeMap::new()).await.unwrap();
    let key = held.object.key(candidate, held.manifest).unwrap();
    inventory.release_legal_hold(&key, &held.version).await.unwrap();
    let result = inclusion().run_with_authority(&authority).await;
    inventory.acquire_legal_hold(&key, &held.version).await.unwrap();
    assert_eq!(result.unwrap_err().code, "rtdb.s3/version-inventory");
    assert_eq!(inclusion().run_with_authority(&authority).await.unwrap(), proof);

    source_cluster.shutdown().await.unwrap();
    destination_cluster.shutdown().await.unwrap();
}
