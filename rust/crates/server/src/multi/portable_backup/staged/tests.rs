use std::{
    io::Write as _,
    os::unix::fs::{MetadataExt as _, OpenOptionsExt as _, PermissionsExt as _},
    path::Path,
    sync::atomic::{AtomicBool, AtomicUsize, Ordering},
};

use ring::{
    rand::{SecureRandom, SystemRandom},
    signature::{Ed25519KeyPair, KeyPair},
};
use rtdb_db::HoldRef;
use rtdb_storage::{ObjectKey, ObjectVersionHold, remote::decode_provider_key};
use rtdb_stream_journal::{
    Genesis, Journal as _, StreamJournal,
    testing::{Cluster, Options, genesis},
    text::{genesis_to_text, stream_to_text},
};
use rtdb_types::PhysicalObjectVersion;
use tracing::instrument::WithSubscriber;

use super::super::held_objects::{Acquirer, Attester, Readback, Verifier};
use super::*;
use crate::multi::activation::{ActivationOptions, HostedDurability, HostedParkOrder, HostedPreparation, HostedReservation, HostedWakeOrder};

const PRINCIPAL: &str = "urn:logkeeper:client:signed-hosted-stage";
const DATABASE: &str = "xtdb";
const SYNC: rtdb_storage::AppleSync = rtdb_storage::AppleSync::Full;

async fn bound_journal(cluster: &Cluster, path: &Path) -> (Arc<StreamJournal>, Arc<root_stream::RootStream>) {
    let journal = Arc::new(StreamJournal::for_cluster(cluster, PRINCIPAL).unwrap());
    let genesis = genesis(cluster, 9);
    let root = journal.create(genesis.clone()).await.unwrap();
    write_binding(cluster, path, &genesis);
    let bindings = root_stream::RootStream::connect(journal.clone(), root, genesis).await.unwrap();
    (journal, bindings)
}

async fn bound_activation_namespace(cluster: &Cluster, path: &Path) {
    let journal = StreamJournal::for_cluster(cluster, PRINCIPAL).unwrap();
    let genesis = journal.namespace_genesis().await.unwrap();
    journal.create(genesis.clone()).await.unwrap();
    write_binding(cluster, path, &genesis);
}

fn write_binding(cluster: &Cluster, path: &Path, genesis: &Genesis) {
    write_json(
        path,
        &json!({
            "url": cluster.url(),
            "anchor": cluster.anchor_file(),
            "tls_dir": cluster.credentials_dir(PRINCIPAL),
            "root": stream_to_text(genesis.stream_id()),
            "root_genesis": genesis_to_text(genesis),
        }),
    );
}

fn write_json(path: &Path, document: &Value) {
    fs::write(path, serde_json::to_vec(document).unwrap()).unwrap();
}

fn aws(config: &rtdb_s3::S3Config, operation: &str, fields: &[&str]) -> Value {
    let result = std::process::Command::new("aws")
        .args([
            "--no-cli-pager",
            "--endpoint-url",
            config.endpoint.as_deref().unwrap(),
            "--region",
            config.region.as_deref().unwrap(),
            "s3api",
            operation,
            "--bucket",
            &config.bucket,
        ])
        .args(fields)
        .output()
        .unwrap();
    assert!(result.status.success(), "{operation}: {}", String::from_utf8_lossy(&result.stderr));
    if result.stdout.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&result.stdout).unwrap()
    }
}

fn locked_bucket(endpoint: &str) -> rtdb_s3::S3Config {
    let mut config = rtdb_s3::S3Config::new(format!("rtdb-backup-hold-test-stage-{}", Uuid::new_v4().simple()));
    config.endpoint = Some(endpoint.to_owned());
    config.region = Some("us-east-1".into());
    aws(&config, "create-bucket", &["--object-lock-enabled-for-bucket"]);
    config
}

fn path_text(path: &Path) -> String {
    path.to_str().unwrap().to_owned()
}

fn object_key(version: &PhysicalObjectVersion) -> ObjectKey {
    decode_provider_key(version.key.strip_prefix("multi/").unwrap()).unwrap()
}

async fn backup(action: &str, fields: BTreeMap<String, String>) -> Result<Value> {
    let args = std::iter::once(action.to_owned()).chain(fields.into_iter().flat_map(|(key, value)| [key, value]));
    MultiBackupOptions::parse(args)?.run(SYNC).await
}

#[test]
#[ignore = "requires a disposable loopback S3 service with Object Lock and the AWS CLI"]
fn signed_hosted_stage_replays_the_same_package_after_source_retirement() {
    run_hosted_stage(SourceState::CurrentSurvivor);
}

#[test]
#[ignore = "requires a disposable loopback S3 service with Object Lock and the AWS CLI"]
fn signed_hosted_stage_falls_back_to_the_backup_when_every_source_keeper_is_down() {
    run_hosted_stage(SourceState::Offline);
}

#[test]
#[ignore = "requires a disposable loopback S3 service with Object Lock and the AWS CLI"]
fn fresh_alias_recovers_an_archived_cut_without_source_authority() {
    run_hosted_stage(SourceState::FreshAlias);
}

#[test]
#[ignore = "requires a disposable loopback S3 service with Object Lock and the AWS CLI"]
fn signed_hosted_stage_selects_a_newer_portable_cut_over_a_usable_survivor() {
    run_hosted_stage(SourceState::OlderSurvivor);
}

#[test]
#[ignore = "requires a disposable loopback S3 service with Object Lock and the AWS CLI"]
fn signed_hosted_reaper_recovers_offline_source_without_a_broker_socket() {
    run_hosted_stage(SourceState::Reaper);
}

#[test]
#[ignore = "requires a disposable loopback S3 service with Object Lock and the AWS CLI"]
fn signed_hosted_reaper_adopts_the_exact_parked_cut_after_source_quorum_loss() {
    run_hosted_stage(SourceState::ParkedReaper);
}

#[test]
#[ignore = "requires a disposable loopback S3 service with Object Lock and the AWS CLI"]
fn signed_lossless_move_reuses_the_staged_version_and_copies_the_final_delta() {
    run_hosted_stage(SourceState::Prestage);
}

#[test]
#[ignore = "requires a disposable loopback S3 service with Object Lock and the AWS CLI"]
fn signed_prepared_move_resumes_staged_custody_without_the_source() {
    if let Ok(interruption) = std::env::var("RTDB_TEST_INTERRUPT_STAGE") {
        let (control, authority, cell, fields, path, boundary): (PathBuf, Uuid, Uuid, BTreeMap<String, String>, PathBuf, InterruptAt) =
            serde_json::from_str(&interruption).unwrap();
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
            let control = crate::config::JournalFile::read(&control).unwrap();
            let operator = ActivationAuthority::hosted_operator_fixture(&control, authority, cell).await.unwrap();
            let stage = Stage::parse(fields).unwrap();
            let io = RecoveryIo { interrupt: Some((boundary, path.clone())), ..Default::default() };
            if matches!(boundary, InterruptAt::DeltaChecking | InterruptAt::DeltaExpiry) {
                let reservation = Box::pin(stage.reserve_delta(&operator)).with_subscriber(io).await;
                panic!("expected a paused delta admission, got {reservation:?}");
            }
            if boundary == InterruptAt::DeltaReserved {
                let candidate = Candidate::load(&operator, &stage.destination.name, stage.operation).await.unwrap();
                let watermark = candidate.prepared_move.unwrap().watermark.cut;
                let recovery = Box::pin(stage.resume_delta(&operator, watermark)).with_subscriber(io).await;
                panic!("expected an interruption before freeze, got {recovery:?}");
            }
            let installed = Box::pin(stage.install(&operator, None, None)).with_subscriber(io).await;
            if boundary == InterruptAt::HoldRequest {
                assert!(installed.is_err(), "abandonment must defeat a delayed hold request");
                return;
            }
            let installed = installed.unwrap();
            assert_eq!(boundary, InterruptAt::UploadClose);
            signal_installer_interruption(&path, Some(&installed.receipt));
        });
        return;
    }
    run_hosted_stage(SourceState::PreparedResume);
}

#[test]
#[ignore = "requires a disposable loopback S3 service with Object Lock and the AWS CLI"]
fn signed_prepared_move_resumes_the_fixed_restore_after_installer_seals() {
    run_hosted_stage(SourceState::PreparedAfterAppend);
}

#[test]
#[ignore = "requires a disposable loopback S3 service with Object Lock and the AWS CLI"]
fn signed_bounded_move_refreshes_and_installs_the_held_restore_without_source() {
    for (history_writes, files) in [(1, 1), (64, 1), (64, 16)] {
        run_hosted_stage(SourceState::PreparedBeforeAppend { history_writes, files });
    }
}

#[test]
#[ignore = "requires a disposable loopback S3 service with Object Lock and the AWS CLI"]
fn abandoned_prepared_move_retires_versions_before_a_delayed_legal_hold() {
    run_hosted_stage(SourceState::PreparedAbandoned);
}

#[test]
#[ignore = "requires a disposable loopback S3 service with Object Lock and the AWS CLI"]
fn bounded_move_recovers_a_lost_reservation_coordinator() {
    for crash in [ReservationCrash::CheckingFits, ReservationCrash::CheckingOverruns, ReservationCrash::Reserved] {
        run_hosted_stage(SourceState::ReservationCoordinator(crash));
    }
}

fn signal_installer_interruption(path: &Path, receipt: Option<&StageReceipt>) -> ! {
    let pending = path.with_extension("tmp");
    write_json(&pending, &serde_json::to_value(receipt).unwrap());
    fs::rename(pending, path).unwrap();
    std::thread::sleep(Duration::from_secs(30));
    panic!("installer interruption was never delivered");
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
enum InterruptAt {
    DeltaChecking,
    DeltaExpiry,
    DeltaReserved,
    RestorePoint,
    RestoreCommit,
    UploadClose,
    HoldRequest,
}

fn start_installer(
    control: &Path, authority: Uuid, cell: Uuid, fields: BTreeMap<String, String>, path: &Path, boundary: InterruptAt,
) -> std::process::Child {
    let child_test = format!("{}::signed_prepared_move_resumes_staged_custody_without_the_source", module_path!());
    std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--ignored", "--exact", child_test.trim_start_matches("rtdb_server::"), "--nocapture"])
        .env("RTDB_TEST_INTERRUPT_STAGE", serde_json::to_string(&(control, authority, cell, fields, path, boundary)).unwrap())
        .spawn().unwrap()
}

async fn wait_for_installer(child: &mut std::process::Child, path: &Path) -> Option<StageReceipt> {
    tokio::time::timeout(Duration::from_secs(25), async {
        loop {
            if let Ok(bytes) = fs::read(path) {
                break serde_json::from_slice(&bytes).unwrap();
            }
            assert!(child.try_wait().unwrap().is_none(), "installer exited before committing custody");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }).await.unwrap()
}

#[derive(Default)]
struct RecoveryIo {
    full_reads: AtomicUsize,
    full_folds: AtomicUsize,
    custody_checks: AtomicUsize,
    point_reads: AtomicUsize,
    restore_point_reads: AtomicUsize,
    prepared_hold_requests: AtomicUsize,
    quorum_expiry_waits: AtomicUsize,
    interrupt: Option<(InterruptAt, PathBuf)>,
    wrote_restore_root: AtomicBool,
    append_admission: std::sync::Mutex<Option<(
        tokio::sync::oneshot::Sender<()>, std::sync::mpsc::Receiver<()>,
    )>>,
}

impl tracing::Subscriber for RecoveryIo {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        metadata.target() == "rtdb::recovery"
            || metadata.target() == "rtdb_db::recovery"
            || metadata.target() == "rtdb_db::journal"
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id { tracing::span::Id::from_u64(1) }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        #[derive(Default)]
        struct Fields { message: String, appended: bool, prepared_drain: bool, quorum_expiry: bool }
        impl tracing::field::Visit for Fields {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                match field.name() {
                    "message" => self.message = format!("{value:?}"),
                    "refusal" => self.appended = format!("{value:?}") == "None",
                    "phase" => self.prepared_drain = format!("{value:?}") == "\"drain_prepared_source_grants\"",
                    "evidence" => self.quorum_expiry = format!("{value:?}") == "\"quorum_clock\"",
                    _ => {}
                }
            }
        }
        let mut fields = Fields::default();
        event.record(&mut fields);
        let counter = match fields.message.trim_matches('"') {
            "Acquired journal mutation serving permit" => {
                let admission = self.append_admission.lock().unwrap().take();
                if let Some((entered, release)) = admission {
                    tokio::task::block_in_place(|| {
                        entered.send(()).unwrap();
                        release.recv_timeout(Duration::from_secs(20)).unwrap();
                    });
                }
                return;
            }
            "Prepared delta admission paused" => {
                if let Some((InterruptAt::DeltaChecking, path)) = &self.interrupt {
                    signal_installer_interruption(path, None);
                }
                return;
            }
            "Prepared source grant expiry recorded" => {
                if let Some((InterruptAt::DeltaExpiry, path)) = &self.interrupt {
                    signal_installer_interruption(path, None);
                }
                return;
            }
            "recovery phase" if fields.prepared_drain && fields.quorum_expiry => &self.quorum_expiry_waits,
            "Prepared delta reservation ready to freeze" => {
                if let Some((InterruptAt::DeltaReserved, path)) = &self.interrupt {
                    signal_installer_interruption(path, None);
                }
                return;
            }
            "Admitted prepared hold request" => {
                let count = self.prepared_hold_requests.fetch_add(1, Ordering::Relaxed);
                if let Some((InterruptAt::HoldRequest, path)) = &self.interrupt
                    && count == 1
                {
                    let pending = path.with_extension("tmp");
                    write_json(&pending, &serde_json::Value::Null);
                    fs::rename(pending, path).unwrap();
                    let resume = path.with_extension("resume");
                    let deadline = Instant::now() + Duration::from_secs(25);
                    while !resume.exists() {
                        assert!(Instant::now() < deadline, "hold request was never resumed");
                        std::thread::sleep(Duration::from_millis(10));
                    }
                }
                return;
            }
            "Read prepared checkpoint image" => &self.full_reads,
            "Folded full prepared checkpoint" => &self.full_folds,
            "Verified prepared restore custody from metadata" => &self.custody_checks,
            "Prepared checkpoint point facts" => &self.point_reads,
            "Opened destination restore point" | "Opened reserved destination restore point" => &self.restore_point_reads,
            "Retained destination restore point" => {
                if let Some((InterruptAt::RestorePoint, path)) = &self.interrupt {
                    signal_installer_interruption(path, None);
                }
                return;
            }
            "Wrote prepared restore root" => {
                self.wrote_restore_root.store(true, Ordering::Relaxed);
                return;
            }
            "Appended a journal quorum group" => {
                if let Some((InterruptAt::RestoreCommit, path)) = &self.interrupt
                    && fields.appended && self.wrote_restore_root.load(Ordering::Relaxed)
                {
                    signal_installer_interruption(path, None);
                }
                return;
            }
            _ => return,
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }
}

#[test]
#[ignore = "profiles recovery against disposable loopback S3 with Object Lock and the AWS CLI"]
fn signed_hosted_recovery_profiles_checkpoint_bytes_and_object_count() {
    crate::logging::install(
        crate::logging::LogConfig::from_environment(crate::logging::process_environment()).unwrap(),
        crate::logging::LogOutput::Stderr,
    ).unwrap();
    let mib = 1 << 20;
    for (bytes, objects) in [(mib, 1), (16 * mib, 1), (16 * mib, 16)] {
        run_hosted_stage(SourceState::Profile { bytes, objects });
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ReservationCrash {
    CheckingFits,
    CheckingOverruns,
    Reserved,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SourceState {
    CurrentSurvivor,
    Offline,
    FreshAlias,
    OlderSurvivor,
    Reaper,
    ParkedReaper,
    Prestage,
    PreparedResume,
    PreparedAfterAppend,
    PreparedBeforeAppend { history_writes: u8, files: usize },
    PreparedAbandoned,
    ReservationCoordinator(ReservationCrash),
    Profile { bytes: usize, objects: usize },
}

fn run_hosted_stage(source_state: SourceState) {
    std::thread::Builder::new()
        .stack_size(32 << 20)
        .spawn(move || {
            let mut runtime = if matches!(source_state, SourceState::PreparedAfterAppend | SourceState::PreparedBeforeAppend { .. }) {
                tokio::runtime::Builder::new_current_thread()
            } else {
                let mut runtime = tokio::runtime::Builder::new_multi_thread();
                runtime.worker_threads(4).thread_stack_size(32 << 20);
                runtime
            };
            runtime
                .enable_all()
                .build()
                .unwrap()
                .block_on(stage_round_trip(source_state));
        })
        .unwrap()
        .join()
        .unwrap();
}

async fn stage_round_trip(source_state: SourceState) {
    let parked = source_state == SourceState::ParkedReaper;
    let after_append = source_state == SourceState::PreparedAfterAppend;
    let before_append = matches!(source_state, SourceState::PreparedBeforeAppend { .. } | SourceState::PreparedAbandoned);
    let (history_writes, file_count) = match source_state {
        SourceState::PreparedBeforeAppend { history_writes, files } => (history_writes, files),
        _ => (1, 1),
    };
    let budget = match source_state {
        SourceState::ReservationCoordinator(ReservationCrash::CheckingOverruns) => Some(0),
        SourceState::PreparedBeforeAppend { .. } | SourceState::ReservationCoordinator(_) => Some(1),
        _ => None,
    }.map(|records| rtdb_db::PreparedDelta { records, bytes: 8 << 20, objects: 0 });
    let prepared_resume = before_append || after_append || source_state == SourceState::PreparedResume
        || matches!(source_state, SourceState::ReservationCoordinator(_));
    let planned = prepared_resume || source_state == SourceState::Prestage;
    let supply_archive = matches!(source_state, SourceState::Offline | SourceState::OlderSurvivor | SourceState::Reaper | SourceState::ParkedReaper);
    let endpoint = std::env::var("RTDB_BACKUP_HOLD_TEST_ENDPOINT").unwrap();
    assert_eq!(url::Url::parse(&endpoint).unwrap().host_str(), Some("127.0.0.1"));
    let source_objects = locked_bucket(&endpoint);
    let destination_objects = locked_bucket(&endpoint);
    let files = tempfile::Builder::new()
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir()
        .unwrap();
    let source_vault = files.path().join("source-keys");
    let destination_vault = files.path().join("destination-keys");
    FileKms::create_directory(&source_vault).unwrap();
    FileKms::create_directory(&destination_vault).unwrap();
    let source_file = files.path().join("source.json");
    let destination_file = files.path().join("destination.json");
    let control_file = files.path().join("control.json");
    let archive_file = files.path().join("portable-backup");

    let source_cell = Uuid::new_v4();
    let destination_cell = Uuid::new_v4();
    let source_deployment = Uuid::new_v4();
    let use_quorum_expiry = source_state == SourceState::ReservationCoordinator(ReservationCrash::CheckingFits);
    let control_options = Options::new([PRINCIPAL]);
    let control_options = if use_quorum_expiry { control_options.timed() } else { control_options };
    let mut control_cluster = Cluster::start(control_options).await.unwrap();
    let mut source_cluster = Cluster::start(Options::new([PRINCIPAL])).await.unwrap();
    let mut destination_cluster = Cluster::start(Options::new([PRINCIPAL])).await.unwrap();
    bound_activation_namespace(&control_cluster, &control_file).await;
    let control_profile = files.path().join("activation.json");
    write_json(&control_profile, &json!({"shards": [&control_file]}));
    let (identity, _) = ActivationAuthority::profile_identity(&control_profile).unwrap();
    let (source, _) = bound_journal(&source_cluster, &source_file).await;
    let (destination, _) = bound_journal(&destination_cluster, &destination_file).await;
    let destination_binding = crate::config::JournalFile::read(&destination_file).unwrap();
    destination.delete(destination_binding.root).await.unwrap();

    let prefix = ObjectKey::new("multi").unwrap();
    let inventory = destination_objects.versioned_inventory(&prefix, &BTreeMap::new()).await.unwrap();
    let destination_io = IoRegion::new();
    let destination_store = destination_objects
        .open(&prefix, &BTreeMap::new(), destination_io.clone())
        .await
        .unwrap();
    let destination_keys = Arc::new(FileKms::open(&destination_vault, || SystemClock.now().0).unwrap());
    let signing_key = files.path().join("attester.pkcs8");
    let generated = Ed25519KeyPair::generate_pkcs8(&SystemRandom::new()).unwrap();
    fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&signing_key)
        .unwrap()
        .write_all(generated.as_ref())
        .unwrap();
    let signer = Ed25519KeyPair::from_pkcs8(generated.as_ref()).unwrap();
    let socket = files.path().join("authority.sock");
    let broker_config = files.path().join("broker.json");
    let mut configuration = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&broker_config)
        .unwrap();
    serde_json::to_writer(
        &mut configuration,
        &json!({
            "authority_id": identity,
            "authority_journal": control_profile,
            "operator_uids": [fs::metadata(files.path()).unwrap().uid()],
            "destination_attestors": { (destination_cell.to_string()): signer.public_key().as_ref().to_vec() },
            "destination_journal_readers": { (destination_cell.to_string()): {
                "journal_binding": destination_file,
                "require_object_custody": true,
                "object_namespace": inventory.namespace(),
            }},
        }),
    )
    .unwrap();
    drop(configuration);
    let broker = ActivationOptions::parse(
        [
            "serve".into(),
            "--authority-socket".into(),
            path_text(&socket),
            "--broker-config".into(),
            path_text(&broker_config),
        ]
        .into_iter(),
    )
    .unwrap();
    let broker = tokio::spawn(broker.run(SYNC));
    tokio::time::timeout(Duration::from_secs(5), async {
        while !broker.is_finished() && tokio::net::UnixStream::connect(&socket).await.is_err() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    if broker.is_finished() {
        panic!("activation broker failed to start: {:?}", broker.await);
    }
    let control_binding = crate::config::JournalFile::read(&control_file).unwrap();
    let media = HostedDurability::new(source.anchor(), Uuid::new_v4(), [7; 32]).unwrap();
    let (commissioner, source_genesis) = if parked || planned {
        let commissioner = ActivationAuthority::hosted_operator_fixture(&control_binding, identity, source_cell).await.unwrap();
        let reservation = HostedReservation { installation: source_deployment, org: "acme".into(), attempt: std::num::NonZeroU64::MIN };
        let HostedPreparation::NeedsCommissioning(genesis) = commissioner
            .prepare_reserved_hosted_application(DATABASE, &source, media, reservation).await.unwrap()
        else { panic!("expected a fresh hosted installation"); };
        (commissioner, genesis)
    } else {
        ActivationAuthority::prepare_hosted_fixture(&control_binding, identity, DATABASE, source_deployment, source_cell, &source).await.unwrap()
    };
    let authority = ActivationAuthority::connect_reader(&control_binding, identity).await.unwrap();
    let predecessor = authority.binding(DATABASE).await.unwrap();
    let source_stream = source_genesis.stream_id();
    let source_binding = crate::config::JournalFile::read(&source_file).unwrap();
    source.delete(source_binding.root).await.unwrap();
    let scope = ActivationScope::for_cell(identity, DATABASE, Some(source_cell)).unwrap();
    let source_io = IoRegion::new();
    let store = source_objects.open(&prefix, &BTreeMap::new(), source_io.clone()).await.unwrap();
    let keys = Arc::new(FileKms::open(&source_vault, || SystemClock.now().0).unwrap());
    let mut database = MultiDatabase::new(
        MultiOptions {
            database: predecessor.incarnation,
            stream: source_stream,
            node: Ipv4Addr::LOCALHOST.into(),
            lease_micros: match source_state {
                SourceState::ReservationCoordinator(_) => 10_000_000,
                SourceState::PreparedBeforeAppend { .. } => 60_000_000,
                _ => WRITER_LEASE_MICROS,
            },
            drift_micros: CLOCK_DRIFT_MICROS,
        },
        source.clone(),
        store,
        keys,
        Arc::new(|| SystemClock.now()),
    )
    .unwrap()
    .with_history_journal(source.clone())
    .with_activation_scope(scope)
    .unwrap()
    .with_stream_genesis(source_genesis)
    .unwrap();
    database.create().await.unwrap();
    commissioner.commission_bound_application(DATABASE, predecessor, &source).await.unwrap();
    let history_id = authority.history_id(DATABASE, predecessor).await.unwrap();
    if planned {
        commissioner.enable_portable_pages(DATABASE, predecessor).await.unwrap();
        database = database.with_portable_pages(history_id, Duration::from_secs(30 * 60)).unwrap();
    }
    if budget.is_some() {
        let serving = commissioner.serving_authority_for_cell(DATABASE, predecessor, Some(source_cell)).unwrap();
        database = database.with_serving_authority(serving);
    }
    acquire_writer(&mut database).await.unwrap();
    let attachments = if let SourceState::Profile { bytes, objects } = source_state {
        let random = SystemRandom::new();
        let mut payload = vec![0u8; bytes / objects];
        let mut attachments = Vec::with_capacity(objects);
        for _ in 0..objects {
            random.fill(&mut payload).unwrap();
            attachments.push(database.write_file(&payload).await.unwrap());
        }
        attachments
    } else {
        let mut files = vec![database.write_file(b"portable object").await.unwrap()];
        for index in 1..file_count {
            files.push(database.write_file(format!("portable object {index}").as_bytes()).await.unwrap());
        }
        files
    };
    database.checkpoint(attachments.clone()).await.unwrap();
    if source_state == SourceState::FreshAlias {
        use super::super::alias_archive::{AliasArchivePlacement, AliasDestination, RecoverAlias};

        struct Placement<'a> {
            authority: &'a ActivationAuthority,
            installation: Uuid,
            fail_publication_once: std::sync::atomic::AtomicBool,
        }

        #[async_trait::async_trait]
        impl AliasArchivePlacement for Placement<'_> {
            async fn reserve(&self, destination: &AliasDestination, published: bool) -> Result<()> {
                assert_eq!(destination.name, "saved-archive");
                assert_eq!(destination.installation, self.installation);
                assert_eq!(destination.organization, "acme");
                if published {
                    assert!(self.authority.active_hosted_binding(&destination.name, self.installation, &destination.organization).await?.is_some());
                }
                Ok(())
            }

            async fn publish(&self, destination: &AliasDestination) -> Result<()> {
                assert!(self.authority.active_hosted_binding(&destination.name, self.installation, &destination.organization).await?.is_some());
                if self.fail_publication_once.swap(false, std::sync::atomic::Ordering::AcqRel) {
                    return Err(Anomaly::new(AnomalyCategory::Unavailable, "test/placement-response", "Placement reply was lost"));
                }
                Ok(())
            }
        }
        let source_key_vault = FileKms::open(&source_vault, || SystemClock.now().0).unwrap();
        source_key_vault.enroll_recovery_vault().await.unwrap();
        let original_cut = source.head(source_stream).await.unwrap();
        let portable = database.portable_backup().await.unwrap();
        export_archive(&archive_file, portable, SYNC).unwrap();
        drop(database);
        source_io.close_and_wait().await;
        source_cluster.shutdown().await.unwrap();
        assert!(source.head(source_stream).await.is_err());

        let target = "saved-archive";
        let operation = Uuid::new_v4();
        let installation = Uuid::new_v4();
        let operator = ActivationAuthority::hosted_operator_fixture(&control_binding, identity, destination_cell).await.unwrap();
        let fields = BTreeMap::from([
            ("--database".into(), target.into()), ("--installation".into(), installation.to_string()),
            ("--organization".into(), "acme".into()), ("--install-attempt".into(), "1".into()),
            ("--operation-id".into(), operation.to_string()), ("--incarnation".into(), predecessor.incarnation.to_string()),
            ("--application-anchor".into(), path_text(&source_cluster.anchor_file())),
            ("--application-stream".into(), stream_to_text(source_stream)), ("--archive".into(), path_text(&archive_file)),
            ("--archive-key-vault".into(), path_text(&source_vault)), ("--journal".into(), path_text(&destination_file)),
            ("--key-vault".into(), path_text(&destination_vault)), ("--bucket".into(), destination_objects.bucket.clone()),
            ("--region".into(), "us-east-1".into()), ("--s3-endpoint".into(), endpoint.clone()),
        ]);
        let placement = Placement { authority: &operator, installation, fail_publication_once: true.into() };
        let mut wrong_name = fields.clone();
        wrong_name.insert("--database".into(), DATABASE.into());
        assert!(RecoverAlias::parse(wrong_name).unwrap().restore(&operator, &placement).await.is_err());
        assert_eq!(authority.binding(DATABASE).await.unwrap(), predecessor);
        assert!(authority.active_hosted_binding(target, installation, "acme").await.unwrap().is_none());
        let restore = RecoverAlias::parse(fields.clone()).unwrap();
        assert_eq!(restore.restore(&operator, &placement).await.unwrap_err().code, "test/placement-response");
        let first = restore.restore(&operator, &placement).await.unwrap();
        assert_eq!(restore.restore(&operator, &placement).await.unwrap(), first);
        let binding: Binding = serde_json::from_value(first["binding"].clone()).unwrap();
        let active = authority.active_hosted_binding(target, installation, "acme").await.unwrap().unwrap();
        assert_eq!(active.binding, binding);
        assert_eq!(active.cell, destination_cell);
        assert_eq!(authority.history_id(target, binding).await.unwrap().uuid(), binding.incarnation);
        assert_ne!(binding.incarnation, predecessor.incarnation);
        assert_eq!(serde_json::from_value::<SignedApplicationCut>(first["source_cut"].clone()).unwrap().through, original_cut);
        assert_eq!(authority.binding(DATABASE).await.unwrap(), predecessor);
        let mut changed_operation = fields;
        changed_operation.insert("--operation-id".into(), Uuid::new_v4().to_string());
        assert!(RecoverAlias::parse(changed_operation).unwrap().restore(&operator, &placement).await.is_err());
        let hosted = HostedDatabase { name: target.into(), journal: destination_binding.clone(), key_vault: destination_vault, objects: destination_objects };
        let (mut restored, _) = hosted.open(
            binding.incarnation, operator.scope(target).unwrap(), destination_store.clone(), destination_keys.clone(),
        ).unwrap();
        let installed = restored.installed_backup().await.unwrap().unwrap();
        assert_eq!(installed.source_incarnation(), predecessor.incarnation);
        assert_eq!(installed.signed_source_cut().through, original_cut);
        assert!(installed.page_custody().is_none());
        let relocated = restored.installed_backup_file_relocations().await.unwrap();
        assert_eq!(relocated.len(), attachments.len());
        let first = relocated.iter().find(|file| file.source_file == attachments[0]).unwrap().destination_file;
        let file = rtdb_store::read_file(destination_store.as_ref(), destination_keys.as_ref(), first).await.unwrap();
        assert_eq!(file.bytes.as_slice(), b"portable object");
        destination_io.close_and_wait().await;
        broker.abort();
        control_cluster.shutdown().await.unwrap();
        destination_cluster.shutdown().await.unwrap();
        return;
    }
    if planned {
        use crate::multi::activation::{operator::HostedPublisher, recovery::{Intent, PredecessorStream, SourceAdmission}};
        use rtdb_tx::transact::{Cell, Op, Outcome, Row, Transact, Window};
        use rtdb_types::{EntityId, StructFields, TableRef, Value as CellValue, rtdb_v1::MAIN_BRANCH};

        let write = |key| Transact {
            key: vec![key; 16],
            require: Vec::new(), window: Window::default(), guards: Vec::new(),
            ops: vec![Op::Put {
                branch: MAIN_BRANCH.into(), table: TableRef::new("public", "move_writes"), if_absent: false,
                rows: vec![Row {
                    id: EntityId::Integer(i64::from(key)), valid: None, custody_group: None,
                    protected_columns: Vec::new(), custody_payload: None,
                    cells: StructFields::from([("value".into(), Cell::Value(CellValue::I64(i64::from(key))))]),
                }],
            }],
            otherwise: Vec::new(), requires: Vec::new(), custody_request_digest: None, request_memory: None,
        };
        let early_write = database.transact(&write(1)).await.unwrap();
        assert_eq!(early_write.outcome, Outcome::Then);
        let first_page = rtdb_crypt::tokens::PageToken {
            basis: early_write.basis, clock: early_write.system_time, offset: 2, request: [5; 32],
        };
        let continuation = database.token_authority().seal_page(&first_page).await.unwrap();
        let mut history = Vec::new();
        for key in 8..(7 + history_writes) {
            let written = database.transact(&write(key)).await.unwrap();
            assert_eq!(written.outcome, Outcome::Then);
            history.push(written);
        }
        let reader = ActivationAuthority::hosted_operator_fixture(&control_binding, identity, destination_cell).await.unwrap();
        let operation = Operation { predecessor, operation_id: Uuid::new_v4() };
        let intent = Intent { operation, destination_cell: Some(destination_cell), loss_policy: LossPolicy::Lossless };
        reader.begin_recovery(DATABASE, intent, None).await.unwrap();
        fs::write(&archive_file, database.portable_backup().await.unwrap().into_bytes()).unwrap();
        let stager = Stage {
            archive: Some(archive_file.clone()), source_key_vault: source_vault.clone(),
            source: BoundSource {
                journal: source_binding, cell: source_cell, objects: source_objects,
            },
            operation,
            destination: HostedDatabase {
                name: DATABASE.into(), journal: destination_binding,
                key_vault: destination_vault, objects: destination_objects,
            },
        };
        let prepared = Box::pin(stager.clone().prestage_bounded(&reader, budget)).await.unwrap();
        assert_eq!(prepared["staged_files"], file_count);
        let abandoned = Candidate::load(&reader, DATABASE, operation).await.unwrap();
        let provisional = if budget.is_some() {
            let uploads = inventory.staging_uploads(identity, abandoned.incarnation).unwrap();
            let version = uploads.reserve_source_archive(Bytes::from_static(b"uncommitted")).await.unwrap();
            let prefix = ObjectKey::new(format!("db/{}/file", abandoned.incarnation)).unwrap();
            let checkpoint = prepared["prepared_checkpoint"].as_str().unwrap();
            let files = inventory.data_versions_under(&prefix).await.unwrap();
            let held = files.into_iter().filter(|(key, _, _)| key.as_str() != checkpoint).collect::<Vec<_>>();
            assert_eq!(held.len(), file_count);
            for (key, version, _) in &held {
                inventory.require_held(key, version).await.unwrap();
            }
            let serving = commissioner.serving_authority_for_cell(DATABASE, predecessor, Some(source_cell)).unwrap();
            serving.acquire().await.unwrap();
            Some((uploads, version))
        } else {
            None
        };
        let replacement = Operation { operation_id: Uuid::new_v4(), ..operation };
        reader.begin_recovery(DATABASE, Intent { operation: replacement, ..intent }, Some(operation.operation_id)).await.unwrap();
        let fields = BTreeMap::from([
            ("--authority-socket".into(), path_text(&socket)),
            ("--database".into(), DATABASE.into()),
            ("--authority-id".into(), identity.to_string()),
            ("--incarnation".into(), abandoned.incarnation.to_string()),
            ("--expected-incarnation".into(), predecessor.incarnation.to_string()),
            ("--expected-revision".into(), predecessor.revision.to_string()),
            ("--operation-id".into(), operation.operation_id.to_string()),
            ("--cell-id".into(), destination_cell.to_string()),
            ("--journal".into(), path_text(&destination_file)),
            ("--key-vault".into(), path_text(&stager.destination.key_vault)),
            ("--bucket".into(), stager.destination.objects.bucket.clone()),
            ("--s3-endpoint".into(), endpoint.clone()),
            ("--region".into(), "us-east-1".into()),
        ]);
        let retired = backup("abandon-object-acquisition", fields.clone()).await.unwrap();
        assert_eq!(backup("abandon-object-acquisition", fields.clone()).await.unwrap(), retired);
        assert_eq!(retired["generation_destroyed"], true);
        assert_eq!(destination.head(StreamId(abandoned.incarnation.as_u128())).await, Err(JournalError::Deleted));
        assert!(inventory.is_empty(&ObjectKey::new(format!("db/{}", abandoned.incarnation)).unwrap()).await.unwrap());
        assert!(Box::pin(stager.clone().prestage(&reader)).await.is_err());
        if let Some((uploads, version)) = provisional {
            assert!(uploads.read_reserved_archive(&version, b"uncommitted".len()).await.is_err());
            assert!(uploads.reserve_source_archive(Bytes::from_static(b"late upload")).await.is_err());
        }

        let operation = replacement;
        let stager = Stage { operation, ..stager };
        if matches!(source_state, SourceState::ReservationCoordinator(_)) {
            acquire_writer(&mut database).await.unwrap();
            fs::write(&archive_file, database.portable_backup().await.unwrap().into_bytes()).unwrap();
        }
        let prepared = Box::pin(stager.clone().prestage_bounded(&reader, budget)).await.unwrap();
        assert_eq!(prepared["staged_files"], file_count);
        assert_eq!(Box::pin(stager.clone().prestage_bounded(&reader, budget)).await.unwrap(), prepared);
        if prepared_resume {
            assert_eq!(prepared["replay_base"], prepared["source_cut"]);
        }
        assert!(!reader.status(DATABASE).await.unwrap().grants_closed);
        let candidate = Candidate::load(&reader, DATABASE, operation).await.unwrap();
        let first = attachments[0];
        let prepared_prefix = ObjectKey::new(format!("db/{}/file", candidate.incarnation)).unwrap();
        let prepared_checkpoint = prepared["prepared_checkpoint"].as_str().map(ObjectKey::new).transpose().unwrap();
        let (mut checkpoint_versions, staged_files): (Vec<_>, Vec<_>) = inventory.data_versions_under(&prepared_prefix).await.unwrap()
            .into_iter().partition(|(key, _, _)| Some(key) == prepared_checkpoint.as_ref());
        assert_eq!(staged_files.len(), file_count);
        let early_destinations: std::collections::BTreeSet<rtdb_format::journal::ObjectId> = staged_files.iter()
            .map(|(key, _, _)| key.to_string().parse().unwrap()).collect();
        let (prepared_key, prepared_version, _) = staged_files[0].clone();
        let destination_media = HostedDurability::new(
            destination.anchor(),
            activation::read_storage_namespace(destination_store.as_ref()).await.unwrap().unwrap(),
            HostedDurability::vault_namespace(destination_keys.recovery_vault_identity().await.unwrap()),
        ).unwrap();
        let placement = reader.prepare_hosted_recovery_placement(
            DATABASE, source_deployment, "acme", operation, &destination, destination_media,
        ).await.unwrap();
        assert_eq!(reader.freeze_recovery(DATABASE, operation).await.unwrap_err().code, "rtdb/recovery-standby-required");
        reader.record_hosted_standby(DATABASE, operation, &placement, destination_media).await.unwrap();
        let stage_fields = |staged: &Stage| BTreeMap::from([
                ("--database".into(), DATABASE.into()),
                ("--expected-incarnation".into(), predecessor.incarnation.to_string()),
                ("--expected-revision".into(), predecessor.revision.to_string()),
                ("--operation-id".into(), operation.operation_id.to_string()),
                ("--source-cell-id".into(), source_cell.to_string()),
                ("--source-journal".into(), path_text(&source_file)),
                ("--source-key-vault".into(), path_text(&source_vault)),
                ("--source-bucket".into(), staged.source.objects.bucket.clone()),
                ("--source-s3-endpoint".into(), endpoint.clone()),
                ("--source-region".into(), "us-east-1".into()),
                ("--journal".into(), path_text(&destination_file)),
                ("--key-vault".into(), path_text(&staged.destination.key_vault)),
                ("--bucket".into(), staged.destination.objects.bucket.clone()),
                ("--s3-endpoint".into(), endpoint.clone()),
                ("--region".into(), "us-east-1".into()),
            ]);
        if let SourceState::ReservationCoordinator(crash) = source_state {
            let watermark = candidate.prepared_move.as_ref().unwrap().watermark.cut;
            assert_eq!(source.head(source_stream).await.unwrap(), watermark.through);
            let request = write(2);
            let (entered, waiting) = tokio::sync::oneshot::channel();
            let (release, released) = std::sync::mpsc::channel();
            let io = RecoveryIo { append_admission: std::sync::Mutex::new(Some((entered, released))), ..Default::default() };
            database = database.with_serving_authority(
                commissioner.serving_authority_for_cell(DATABASE, predecessor, Some(source_cell)).unwrap()
            );
            let append = tokio::spawn(async move {
                let receipt = database.transact(&request).with_subscriber(io).await;
                (database, receipt)
            });
            if tokio::time::timeout(Duration::from_secs(5), waiting).await.unwrap().is_err() {
                let (_, receipt) = append.await.unwrap();
                panic!("the source append completed before reaching its admission gate: {receipt:?}");
            }
            let marker = files.path().join("admission-paused.json");
            let boundary = if use_quorum_expiry { InterruptAt::DeltaExpiry } else { InterruptAt::DeltaChecking };
            let mut coordinator = start_installer(
                &control_file, identity, destination_cell, stage_fields(&stager), &marker, boundary,
            );
            assert!(wait_for_installer(&mut coordinator, &marker).await.is_none());
            let paused = Candidate::load(&reader, DATABASE, operation).await.unwrap().prepared_move.unwrap();
            let Some(SourceAdmission::Checking { grant_expiry, .. }) = paused.admission else {
                panic!("expected a paused delta admission");
            };
            assert_eq!(grant_expiry.is_some(), use_quorum_expiry);
            assert_eq!(source.head(source_stream).await.unwrap(), watermark.through);
            coordinator.kill().unwrap();
            assert!(!coordinator.wait().unwrap().success());
            release.send(()).unwrap();
            let (database, receipt) = append.await.unwrap();
            let late_write = receipt.unwrap();
            let last_source_ack = Instant::now();
            assert_eq!(late_write.outcome, Outcome::Then);

            let view = source.retained_prefix(source_stream).await.unwrap();
            assert_eq!(view.head.0, watermark.through.0 + 1);
            let source_cut = source.cut(source_stream, view.head).await.unwrap();
            let application = ApplicationStream { stream: source_stream, anchor: source.anchor() };
            let source_cut = SignedApplicationCut::verify(&source_cut, application).unwrap();
            if crash == ReservationCrash::Reserved {
                let marker = files.path().join("delta-reserved.json");
                let mut coordinator = start_installer(
                    &control_file, identity, destination_cell, stage_fields(&stager), &marker, InterruptAt::DeltaReserved,
                );
                assert!(wait_for_installer(&mut coordinator, &marker).await.is_none());
                coordinator.kill().unwrap();
                assert!(!coordinator.wait().unwrap().success());
                let pending = Candidate::load(&reader, DATABASE, operation).await.unwrap();
                assert!(!pending.grants_closed);
                let Some(SourceAdmission::Reserved(reserved)) = pending.prepared_move.unwrap().admission else {
                    panic!("expected a durable reservation");
                };
                assert_eq!(reserved.cut, source_cut);
                assert_eq!(reserved.floor, view.floor);
                assert_eq!(reserved.usage.records, 1);
                assert_eq!(reserved.usage.objects, 0);
                let source_grants = commissioner.serving_authority_for_cell(DATABASE, predecessor, Some(source_cell)).unwrap();
                assert!(source_grants.acquire().await.is_err());
            }

            let recovery_config = files.path().join("reservation-reaper.json");
            write_json(&recovery_config, &json!({
                "activation_broker": broker_config,
                "source_cell": source_cell,
                "destination_cell": destination_cell,
                "source_journal": source_file,
                "source_key_vault": source_vault,
                "source_objects": stager.source.objects,
                "attester_journal": destination_file,
                "attestation_signing_key": signing_key,
            }));
            let reaper = crate::multi::HostedRecovery::read(&recovery_config, &stager.destination.journal,
                &stager.destination.key_vault, &stager.destination.objects).await.unwrap();
            let operator = ActivationAuthority::hosted_operator_fixture(&control_binding, identity, destination_cell).await.unwrap();
            let mut cursor = crate::multi::HostedRecoveryCursor::default();
            if use_quorum_expiry { tokio::time::sleep(Duration::from_secs(6)).await; }
            let recovery_io = Arc::new(RecoveryIo::default());
            let status = tokio::time::timeout(Duration::from_secs(30), async {
                loop {
                    reaper.advance_batch(&operator, &mut cursor, |_, _| async { Ok(true) }, |_, _| async { Ok(()) }).await.unwrap();
                    let status = reader.recovery_status(DATABASE, operation).await.unwrap();
                    match &status {
                        Status::Published { .. } => break status,
                        Status::Pending { prepared_move: Some(prepared), .. }
                            if prepared.watermark.cut.through > watermark.through => break status,
                        _ => tokio::time::sleep(Duration::from_millis(25)).await,
                    }
                }
            }).with_subscriber(recovery_io.clone()).await.unwrap();
            assert_eq!(recovery_io.quorum_expiry_waits.load(Ordering::Relaxed), usize::from(use_quorum_expiry));
            if crash == ReservationCrash::CheckingOverruns {
                let Status::Pending { prepared_move: Some(refreshed), grants_closed: false, .. } = status
                else { panic!("an overrun must reopen and refresh the source"); };
                assert_eq!(refreshed.watermark.cut.through.0, watermark.through.0 + 1);
                assert_eq!(refreshed.admission, None);
                let serving = commissioner.serving_authority_for_cell(DATABASE, predecessor, Some(source_cell)).unwrap();
                serving.acquire().await.unwrap();
                drop(database);
                let hosted_source = HostedDatabase {
                    name: DATABASE.into(), journal: stager.source.journal.clone(),
                    key_vault: source_vault.clone(), objects: stager.source.objects.clone(),
                };
                let store = hosted_source.objects.open(&prefix, &BTreeMap::new(), source_io.clone()).await.unwrap();
                let keys = Arc::new(FileKms::open(&hosted_source.key_vault, || SystemClock.now().0).unwrap());
                let (replacement, _) = hosted_source.open(predecessor.incarnation, scope, store, keys).unwrap();
                let mut replacement = replacement.with_serving_authority(serving);
                acquire_writer(&mut replacement).await.unwrap();
                assert_eq!(replacement.transact(&write(3)).await.unwrap().outcome, Outcome::Then);
                replacement.shutdown_writer().await.unwrap();
            } else {
                let Status::Published { binding, installation, sealed_segment_end: Some(sealed), .. } = status
                else { panic!("a fitting tail must publish"); };
                assert_eq!(binding.incarnation, candidate.incarnation);
                assert_eq!(sealed, source_cut.through);
                assert_eq!(serde_json::to_value(installation).unwrap()["signed_authentication"]["source"], json!(source_cut));
                assert_eq!(source.retained_prefix(source_stream).await.unwrap().floor, view.floor);
                assert_eq!(authority.binding(DATABASE).await.unwrap(), binding);
                let old_source = commissioner.serving_authority_for_cell(DATABASE, predecessor, Some(source_cell)).unwrap();
                assert!(old_source.acquire().await.is_err());
                let serving = authority.serving_authority_for_cell(DATABASE, binding, Some(destination_cell)).unwrap();
                let (current, _) = stager.destination.open(binding.incarnation, candidate.scope, destination_store.clone(), destination_keys).unwrap();
                let mut current = current.with_serving_authority(serving);
                acquire_writer(&mut current).await.unwrap();
                let writes = rtdb_db::WritePipeline::start(Arc::new(tokio::sync::Mutex::new(current)));
                let first_successor = writes.transact(write(3)).await.unwrap();
                let write_gap = last_source_ack.elapsed();
                assert_eq!(first_successor.outcome, Outcome::Then);
                assert!(!first_successor.replayed);
                eprintln!("loopback last source acknowledgement to first successor acknowledgement: {write_gap:?}");
                for original in [early_write, late_write] {
                    let recovered = writes.tx_status(&original.key).await.unwrap();
                    assert_eq!(recovered.outcome, original.outcome);
                    assert_eq!(recovered.system_time, original.system_time);
                    assert_eq!(recovered.basis.position(), original.basis.position());
                    assert_eq!(recovered.basis.incarnation(), *binding.incarnation.as_bytes());
                }
                writes.shutdown().await.unwrap();
            }
            broker.abort();
            source_io.close_and_wait().await;
            destination_io.close_and_wait().await;
            source_cluster.shutdown().await.unwrap();
            control_cluster.shutdown().await.unwrap();
            destination_cluster.shutdown().await.unwrap();
            return;
        }
        let target_stream = StreamId(candidate.incarnation.as_u128());
        if after_append {
            let (installer, _) =
                stager.destination.open(candidate.incarnation, candidate.scope, destination_store.clone(), destination_keys.clone()).unwrap();
            let mut installer = installer.with_staged_prepared_restore();
            let first_epoch = destination.verified_writer_epoch(target_stream).await.unwrap();
            for _ in 0..16 {
                installer.begin_staged_restore(operation.operation_id).await.unwrap();
                installer.shutdown_writer().await.unwrap();
            }
            assert_eq!(destination.verified_writer_epoch(target_stream).await.unwrap().0, first_epoch.0 + 16);
            assert_eq!(destination.head(target_stream).await.unwrap(), Lsn(1));
        }
        acquire_writer(&mut database).await.unwrap();
        let late_write = database.transact(&write(2)).await.unwrap();
        assert_eq!(late_write.outcome, Outcome::Then);
        let late = if prepared_resume {
            None
        } else {
            let late = database.write_file(b"the final delta").await.unwrap();
            database.checkpoint(vec![first, late]).await.unwrap();
            Some(late)
        };
        let mut extra_writes = Vec::new();
        let mut reserved_archive = None;
        let mut last_source_ack = None;
        if let Some(budget) = budget {
            assert_eq!(reader.freeze_recovery(DATABASE, operation).await.unwrap_err().code, "rtdb/recovery-delta-required");
            extra_writes.push(database.transact(&write(5)).await.unwrap());
            let refusal = Box::pin(stager.reserve_delta(&reader)).await.unwrap_err();
            assert_eq!(refusal.code, "rtdb/recovery-delta-unavailable");
            let new_file = database.write_file(b"new reachable attachment").await.unwrap();
            database.checkpoint([attachments.as_slice(), &[new_file]].concat()).await.unwrap();
            assert_eq!(Box::pin(stager.reserve_delta(&reader)).await.unwrap_err().code, "rtdb/recovery-delta-unavailable");
            assert!(!reader.status(DATABASE).await.unwrap().grants_closed);
            extra_writes.push(database.transact(&write(6)).await.unwrap());
            database.checkpoint(attachments.clone()).await.unwrap();
            fs::write(&archive_file, database.portable_backup().await.unwrap().into_bytes()).unwrap();
            let refreshed = Box::pin(stager.clone().prestage_bounded(&reader, Some(budget))).await.unwrap();
            let old = prepared["replay_base"]["through"].as_u64().unwrap();
            let watermark = Lsn(refreshed["replay_base"]["through"].as_u64().unwrap());
            assert!(watermark.0 > old);
            assert_eq!(Candidate::load(&reader, DATABASE, operation).await.unwrap().incarnation, candidate.incarnation);
            let checkpoint = ObjectKey::new(refreshed["prepared_checkpoint"].as_str().unwrap()).unwrap();
            checkpoint_versions = inventory.data_versions_under(&prepared_prefix).await.unwrap()
                .into_iter().filter(|(key, _, _)| *key == checkpoint).collect();
            for (key, version, _) in &staged_files {
                inventory.require_held(key, version).await.unwrap();
            }
            let receipts = ObjectKey::new(format!("db/{}/recovery-prestage", candidate.incarnation)).unwrap();
            inventory.purge(&receipts).await.unwrap();
            extra_writes.push(database.transact(&write(7)).await.unwrap());
            last_source_ack = Some(Instant::now());
            let reserved = Box::pin(stager.reserve_delta(&reader)).await.unwrap();
            let admission = serde_json::from_value::<SourceAdmission>(reserved["admission"].clone()).unwrap();
            let SourceAdmission::Reserved(delta) = admission else { panic!("expected a durable source reservation"); };
            assert_eq!(delta.cut.through, Lsn(watermark.0 + budget.records));
            assert_eq!(delta.usage.records, budget.records);
            assert_eq!(delta.usage.objects, 0);
            let replacement = files.path().join("unselected-restore-point");
            fs::write(&replacement, b"unselected restore point").unwrap();
            let uploaded = aws(&stager.destination.objects, "put-object", &[
                "--key", &delta.archive.key, "--body", replacement.to_str().unwrap(),
            ]);
            assert_ne!(uploaded["VersionId"], delta.archive.version);
            reserved_archive = Some(delta.archive);
            let replacement = commissioner.serving_authority_for_cell(DATABASE, predecessor, Some(source_cell)).unwrap();
            assert!(replacement.acquire().await.is_err());
            assert_eq!(Box::pin(stager.reserve_delta(&reader)).await.unwrap(), reserved);
        } else {
            database.shutdown_writer().await.unwrap();
        }
        aws(&stager.source.objects, "delete-object", &["--key", &format!("multi/{first}")]);
        let freeze_started_at = Instant::now();
        reader.freeze_recovery(DATABASE, operation).await.unwrap();
        let Status::Pending { sealed_source: Some(final_cut), .. } = reader.seal_signed_source(
            DATABASE, operation, &source, PredecessorStream::Hosted(source_cell),
        ).await.unwrap() else { panic!("expected the exact final source prefix"); };
        assert!(final_cut.through.0 > prepared["source_cut"]["through"].as_u64().unwrap());
        if prepared_resume {
            let certified = source.cut(source_stream, final_cut.through).await.unwrap();
            assert_eq!(certified.root(), final_cut.root);
        }
        if reserved_archive.is_some() {
            fs::rename(&source_vault, source_vault.with_extension("withdrawn")).unwrap();
            let keepers = source_cluster.keepers();
            source_cluster.lose(&keepers[1..]).await.unwrap();
        }
        let hosted_destination = stager.destination.clone();
        let staged = Stage { archive: None, ..stager };
        let head_before_install = destination.head(target_stream).await.unwrap();
        let receipt = if prepared_resume {
            let fields = stage_fields(&staged);
            let boundary = match source_state {
                SourceState::PreparedBeforeAppend { .. } => InterruptAt::RestorePoint,
                SourceState::PreparedAfterAppend => InterruptAt::RestoreCommit,
                SourceState::PreparedAbandoned => InterruptAt::HoldRequest,
                _ => InterruptAt::UploadClose,
            };
            let path = files.path().join("installer-custody.json");
            let mut child = start_installer(&control_file, identity, destination_cell, fields, &path, boundary);
            let receipt = wait_for_installer(&mut child, &path).await;
            if boundary == InterruptAt::HoldRequest {
                let plan = PreparedInputPlan::read(destination_store.as_ref(), identity, candidate.incarnation)
                    .await.unwrap().unwrap();
                let uploads = inventory.staging_uploads(identity, candidate.incarnation).unwrap();
                assert_eq!(destination.head(target_stream).await.unwrap(), Lsn(1));
                let next = Operation { operation_id: Uuid::new_v4(), ..operation };
                reader.begin_recovery(DATABASE, Intent { operation: next, ..intent }, Some(operation.operation_id)).await.unwrap();
                let abandon = BTreeMap::from([
                    ("--authority-socket".into(), path_text(&socket)),
                    ("--authority-id".into(), identity.to_string()),
                    ("--incarnation".into(), candidate.incarnation.to_string()),
                    ("--journal".into(), path_text(&destination_file)),
                    ("--key-vault".into(), path_text(&hosted_destination.key_vault)),
                    ("--bucket".into(), hosted_destination.objects.bucket.clone()),
                    ("--s3-endpoint".into(), endpoint.clone()),
                    ("--region".into(), "us-east-1".into()),
                ]);
                let retired = backup("abandon-object-acquisition", abandon.clone()).await.unwrap();
                assert_eq!(destination.head(target_stream).await, Err(JournalError::Deleted));
                fs::write(path.with_extension("resume"), []).unwrap();
                assert!(child.wait().unwrap().success());
                assert_eq!(backup("abandon-object-acquisition", abandon).await.unwrap(), retired);
                for (key, version) in plan.targets(&inventory, &uploads, true).unwrap() {
                    assert!(inventory.exact_retirement_absent(&key, version).await.unwrap());
                }
                assert!(destination_keys.generation_destroyed(plan.key_hold.generation).await.unwrap());
                broker.abort();
                source_io.close_and_wait().await;
                destination_io.close_and_wait().await;
                source_cluster.shutdown().await.unwrap();
                control_cluster.shutdown().await.unwrap();
                destination_cluster.shutdown().await.unwrap();
                return;
            }
            child.kill().unwrap();
            assert!(!child.wait().unwrap().success());
            receipt
        } else {
            Some(Box::pin(staged.clone().stage(&reader)).await.unwrap())
        };
        assert_eq!(receipt.is_none(), after_append || before_append);
        if before_append {
            assert_eq!(destination.head(target_stream).await.unwrap(), head_before_install);
            let order = read_staging_order(destination_store.as_ref(), identity, candidate.incarnation).await.unwrap().unwrap();
            destination_keys.require_recovery_key(order.key_hold).await.unwrap();
            let plan = PreparedInputPlan::read(destination_store.as_ref(), identity, candidate.incarnation).await.unwrap().unwrap();
            if let Some(expected) = &reserved_archive {
                assert_eq!(&plan.source_archive, expected);
            }
            let uploads = inventory.staging_uploads(identity, candidate.incarnation).unwrap();
            for (key, version) in plan.targets(&inventory, &uploads, true).unwrap() {
                inventory.require_held(&key, version).await.unwrap();
            }
        }
        let uploads = inventory.staging_uploads(identity, candidate.incarnation).unwrap();
        let recovery_io = Arc::new(RecoveryIo::default());
        let abandoned_epoch = if after_append {
            Some(destination.verified_writer_epoch(target_stream).await.unwrap())
        } else {
            None
        };
        let head_at_interruption = destination.head(target_stream).await.unwrap();
        let committed_restore = if after_append {
            let page = destination.read(target_stream, Lsn(1), 2, Duration::ZERO).await.unwrap();
            assert_eq!(page.floor, Lsn(1));
            assert_eq!(page.head, Lsn(2));
            assert_eq!(page.records.len(), 2);
            let proof = destination.inclusion(target_stream, head_at_interruption, head_at_interruption).await.unwrap();
            Some(proof.verify(destination.anchor()).unwrap().payload_sha256)
        } else {
            None
        };
        if prepared_resume {
            assert_eq!(checkpoint_versions.len(), 1);
            assert!(!uploads.is_closed().await.unwrap());
            if reserved_archive.is_none() {
                fs::rename(&source_vault, source_vault.with_extension("withdrawn")).unwrap();
                let keepers = source_cluster.keepers();
                source_cluster.lose(&keepers[1..]).await.unwrap();
            }
        }
        let resumed = Box::pin(staged.clone().stage(&reader)).with_subscriber(recovery_io.clone()).await.unwrap();
        if let Some(receipt) = receipt {
            assert_eq!(serde_json::to_value(&resumed).unwrap(), serde_json::to_value(receipt).unwrap());
        }
        let receipt = resumed;
        assert_eq!(receipt.intent, candidate.intent);
        assert_eq!(receipt.source_lsn, final_cut.through.0);
        assert_eq!(receipt.page_history, Some(history_id));
        let mut stripped = receipt.clone();
        stripped.page_history = None;
        let verifier = Verifier::from_stage(hosted_destination.clone(), stripped).unwrap();
        let error = Acquirer::from_stage(verifier).acquire_readback(&reader).await.unwrap_err();
        assert_eq!(error.code, "rtdb/backup-object-readback");
        if reserved_archive.is_some() {
            let path = files.path().join("stripped-page-index.json");
            fs::write(&path, b"[]").unwrap();
            let name = format!("multi/db/{}/pages/{}/index", candidate.incarnation, history_id.uuid().simple());
            let changed = aws(&hosted_destination.objects, "put-object", &["--key", &name, "--body", path.to_str().unwrap()]);
            let verifier = Verifier::from_stage(hosted_destination.clone(), receipt.clone()).unwrap();
            let error = Acquirer::from_stage(verifier).acquire_readback(&reader).await.unwrap_err();
            assert_eq!(error.code, "rtdb/page-key-custody");
            aws(&hosted_destination.objects, "delete-object", &["--key", &name, "--version-id", changed["VersionId"].as_str().unwrap()]);
        }
        let installed_head = destination.head(target_stream).await.unwrap();
        if before_append {
            assert_eq!(head_at_interruption, Lsn(1));
            assert_eq!(installed_head, Lsn(2));
            let retry = Box::pin(staged.clone().stage(&reader)).with_subscriber(recovery_io.clone()).await.unwrap();
            assert_eq!(serde_json::to_value(retry).unwrap(), serde_json::to_value(&receipt).unwrap());
            assert_eq!(destination.head(target_stream).await.unwrap(), installed_head);
        } else {
            assert_eq!(installed_head, head_at_interruption);
        }
        if let Some(epoch) = abandoned_epoch {
            assert_eq!(destination.verified_writer_epoch(target_stream).await.unwrap(), epoch);
        }
        assert_eq!(destination.retained_prefix(target_stream).await.unwrap().floor, Lsn(1));
        uploads.require_closed().await.unwrap();
        let scope = receipt.intent.scope().unwrap();
        assert_eq!(inventory.data_versions(&prepared_key).await.unwrap(), [prepared_version.clone()]);
        let path = files.path().join("pre-staged-ciphertext");
        aws(&hosted_destination.objects, "get-object", &[
            "--key", &prepared_version.key, "--version-id", &prepared_version.version, path.to_str().unwrap(),
        ]);
        let replacement = aws(&hosted_destination.objects, "put-object", &[
            "--key", &prepared_version.key, "--body", path.to_str().unwrap(),
        ]);
        let replacement = replacement["VersionId"].as_str().unwrap();
        assert_ne!(replacement, prepared_version.version);
        if prepared_resume {
            let error = Box::pin(staged.stage(&reader)).await.unwrap_err();
            assert_eq!(error.code, "rtdb/backup-prepared-version-changed");
        }
        let verifier = Verifier::from_stage(hosted_destination.clone(), receipt.clone()).unwrap();
        let error = Acquirer::from_stage(verifier).acquire_readback(&reader).await.unwrap_err();
        assert_eq!(error.code, "rtdb/backup-prepared-version-changed");
        aws(&hosted_destination.objects, "delete-object", &["--key", &prepared_version.key, "--version-id", replacement]);
        let verifier = Verifier::from_stage(hosted_destination.clone(), receipt.clone()).unwrap();
        let report = Acquirer::from_stage(verifier).acquire_readback(&reader)
            .with_subscriber(recovery_io.clone()).await.unwrap();
        if let Some(digest) = committed_restore {
            let hold = report.hold.unwrap();
            assert_eq!(hold.id, operation.operation_id);
            assert_eq!(hold.checkpoint.at, installed_head);
            assert_eq!(hold.checkpoint.record_sha256, digest);
        }
        assert!(report.held_versions.contains(&prepared_version));
        let page_namespace = format!("/db/{}/pages/{}/", candidate.incarnation, history_id.uuid().simple());
        assert_eq!(report.held_versions.iter().filter(|version| version.key.contains(&page_namespace)).count(), 2);
        assert!(checkpoint_versions.iter().all(|(_, version, _)| report.held_versions.contains(version) == prepared_resume));
        let publisher = HostedPublisher::read(&broker_config, destination_cell, &hosted_destination.journal, inventory.namespace()).unwrap();
        let attest = || {
            let verifier = Verifier::from_stage(hosted_destination.clone(), receipt.clone()).unwrap();
            Attester::for_readback(verifier, report.clone(), signing_key.clone()).attest(&reader)
        };
        if source_state == SourceState::PreparedResume {
            inventory.release_legal_hold(&prepared_key, &prepared_version).await.unwrap();
            assert!(attest().await.is_err());
            inventory.acquire_legal_hold(&prepared_key, &prepared_version).await.unwrap();
            let replacement = aws(&hosted_destination.objects, "put-object", &[
                "--key", &prepared_version.key, "--body", path.to_str().unwrap(),
            ]);
            let replacement = PhysicalObjectVersion {
                version: replacement["VersionId"].as_str().unwrap().to_owned(), ..prepared_version.clone()
            };
            inventory.acquire_legal_hold(&prepared_key, &replacement).await.unwrap();
            let error = attest().await.unwrap_err();
            assert_eq!(error.code, "rtdb/backup-prepared-version-changed");
            inventory.release_legal_hold(&prepared_key, &replacement).await.unwrap();
            aws(&hosted_destination.objects, "delete-object", &[
                "--key", &replacement.key, "--version-id", &replacement.version,
            ]);
        }
        let proof = attest().with_subscriber(recovery_io.clone()).await.unwrap();
        let published = publisher.complete(&reader, DATABASE, operation, Some((proof.manifest_sha256(), proof))).await.unwrap();
        assert_eq!(published.incarnation, candidate.incarnation);
        assert_eq!(authority.binding(DATABASE).await.unwrap(), published);
        assert!(commissioner.serving_application(DATABASE, source.anchor()).await.unwrap().is_none());
        let serving = authority.serving_authority_for_cell(DATABASE, published, Some(destination_cell)).unwrap();
        let (current, _) = hosted_destination.open(candidate.incarnation, scope, destination_store.clone(), destination_keys).unwrap();
        let current_history = authority.history_id(DATABASE, published).await.unwrap();
        assert_eq!(current_history, history_id);
        let mut current = current.with_serving_authority(serving)
            .with_portable_pages(current_history, Duration::from_secs(60 * 60)).unwrap();
        let tokens = current.token_authority();
        let (resumed_page, issuer) = tokens.resume_page(&continuation).await.unwrap();
        let mut next_page = first_page;
        next_page.basis = rtdb_types::rtdb_v1::Basis::new(*published.incarnation.as_bytes(), first_page.basis.position());
        assert_eq!(resumed_page, next_page);
        next_page.offset += 2;
        let continued = issuer.seal_page(&next_page).await.unwrap();
        assert_eq!(tokens.open_page(&continued).await.unwrap(), next_page);
        assert_eq!(rtdb_crypt::tokens::PageKeyId::from_token(&continued).unwrap(),
            rtdb_crypt::tokens::PageKeyId::from_token(&continuation).unwrap());
        if prepared_resume {
            current = current.with_sql_checkpoints(MemoryBudget::new(64 << 20));
        }
        acquire_writer(&mut current).with_subscriber(recovery_io.clone()).await.unwrap();
        let imported = current.installed_backup().await.unwrap().unwrap();
        assert!(imported.page_keys_unreadable_by().unwrap() > SystemClock.now().0);
        assert!(current.expired_page_key_custody().await.unwrap().is_none());
        if prepared_resume { assert!(current.accepts_checkpoint_point(&write(3))); }
        let current = Arc::new(tokio::sync::Mutex::new(current));
        let writes = rtdb_db::WritePipeline::start(current.clone());
        let written = {
            let _trace = (after_append || before_append).then(|| tracing::subscriber::set_default(recovery_io.clone()));
            writes.transact(write(3)).await.unwrap()
        };
        if let Some(last_source_ack) = last_source_ack {
            assert_eq!(recovery_io.prepared_hold_requests.load(Ordering::Relaxed), 5);
            eprintln!("loopback reserved cutover with {history_writes} seeded writes, {file_count} files and one final record: {:?} from last source ack to first successor ack",
                last_source_ack.elapsed());
        }
        if prepared_resume {
            assert!(current.lock().await.accepts_checkpoint_point(&write(4)));
            assert!(recovery_io.custody_checks.load(Ordering::Relaxed) >= 4);
            assert_eq!(recovery_io.full_reads.load(Ordering::Relaxed), 0);
            assert_eq!(recovery_io.full_folds.load(Ordering::Relaxed), 0);
            if after_append || before_append { assert!(recovery_io.point_reads.load(Ordering::Relaxed) > 0); }
            if before_append { assert_eq!(recovery_io.restore_point_reads.load(Ordering::Relaxed), 1); }
        }
        assert_eq!(destination.retained_prefix(target_stream).await.unwrap().floor, Lsn(1));
        assert_eq!(written.outcome, Outcome::Then);
        assert!(!written.replayed);
        let relocations = current.lock().await.installed_backup_file_relocations().await.unwrap();
        assert_eq!(relocations.len(), if prepared_resume { file_count } else { 2 });
        let reused = relocations.iter().find(|file| file.source_file == first).unwrap().destination_file;
        assert_eq!(relocations.iter().filter(|file| attachments.contains(&file.source_file))
            .map(|file| file.destination_file).collect::<std::collections::BTreeSet<_>>(), early_destinations);
        if let Some(late) = late {
            let new = relocations.iter().find(|file| file.source_file == late).unwrap().destination_file;
            assert!(new.epoch > reused.epoch);
        }
        eprintln!("loopback freeze to first committed write: {:?}", freeze_started_at.elapsed());
        let result = serde_json::to_value(reader.recovery_status(DATABASE, operation).await.unwrap()).unwrap();
        assert_eq!(result["installation"]["source_cut"]["lsn"], final_cut.through.0);
        assert_eq!(result["installation"]["objects_sha256"], json!(report.digest().unwrap()));
        for original in [early_write, late_write].into_iter().chain(history).chain(extra_writes) {
            let recovered = writes.tx_status(&original.key).await.unwrap();
            assert_eq!(recovered.outcome, original.outcome);
            assert_eq!(recovered.system_time, original.system_time);
            assert_eq!(recovered.basis.position(), original.basis.position());
            assert_eq!(recovered.basis.incarnation(), *published.incarnation.as_bytes());
        }
        writes.shutdown().await.unwrap();
        broker.abort();
        source_io.close_and_wait().await;
        destination_io.close_and_wait().await;
        source_cluster.shutdown().await.unwrap();
        control_cluster.shutdown().await.unwrap();
        destination_cluster.shutdown().await.unwrap();
        return;
    }
    let keepers = source_cluster.keepers();
    let wait_for_survivor = async |stream, end| {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if let Some(available) = source.survivors(stream).await.unwrap().into_iter().find(|available| available.end() == end) {
                    break available.keeper().keeper();
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        }).await.unwrap()
    };
    let (earlier, earlier_survivor) = if source_state == SourceState::OlderSurvivor {
        let earlier = source.head(source_stream).await.unwrap();
        let survivor = wait_for_survivor(source_stream, earlier).await;
        source_cluster.partition(PRINCIPAL, survivor);
        database.checkpoint(attachments).await.unwrap();
        (Some(earlier), survivor)
    } else {
        (None, keepers[0])
    };
    database.shutdown_writer().await.unwrap();
    drop(database);
    source_io.close_and_wait().await;
    let through = source.head(source_stream).await.unwrap();
    if parked {
        let order = HostedParkOrder { operation_id: Uuid::new_v4(), binding: predecessor, cell: source_cell, serving_epoch: 0 };
        let cut = commissioner.park_hosted(DATABASE, source_deployment, "acme", order, &source, media).await.unwrap();
        assert_eq!(cut.through, through);
    }
    let survivor = if !supply_archive && earlier.is_none() {
        wait_for_survivor(source_stream, through).await
    } else {
        earlier_survivor
    };
    let other_keepers: Vec<_> = keepers.iter().copied().filter(|keeper| *keeper != survivor).collect();
    let exported_manifest = if supply_archive {
        let export = super::super::hosted_export::Export::parse(BTreeMap::from([
            ("--archive".into(), path_text(&archive_file)),
            ("--authority-journal".into(), path_text(&control_profile)),
            ("--incarnation".into(), predecessor.incarnation.to_string()),
            ("--authority-id".into(), identity.to_string()),
            ("--cell-id".into(), source_cell.to_string()),
            ("--database".into(), DATABASE.into()),
            ("--journal".into(), path_text(&source_file)),
            ("--key-vault".into(), path_text(&source_vault)),
            ("--bucket".into(), source_objects.bucket.clone()),
            ("--region".into(), "us-east-1".into()),
            ("--s3-endpoint".into(), endpoint.clone()),
        ])).unwrap();
        let report = export.run(SYNC).await.unwrap();
        Some(report["manifest_sha256"].clone())
    } else {
        None
    };

    let recover = |action: &str, operation: Uuid, fields: Vec<String>| {
        ActivationOptions::parse(
            [
                action.to_owned(),
                DATABASE.into(),
                "--authority-socket".into(),
                path_text(&socket),
                "--expected-incarnation".into(),
                predecessor.incarnation.to_string(),
                "--expected-revision".into(),
                predecessor.revision.to_string(),
                "--operation-id".into(),
                operation.to_string(),
            ]
            .into_iter()
            .chain(fields),
        )
        .unwrap()
        .run(SYNC)
    };
    let destination_operator = ActivationAuthority::hosted_operator_fixture(&control_binding, identity, destination_cell).await.unwrap();
    let begin = async |supersedes: Option<Uuid>| {
        let operation = Uuid::new_v4();
        let mut fields = vec![
            "--cell-id".into(),
            destination_cell.to_string(),
            "--loss-policy".into(),
            if parked { "lossless" } else { "accept-unknown-tail" }.into(),
        ];
        if let Some(prior) = supersedes {
            fields.extend(["--supersede-operation-id".into(), prior.to_string()]);
        }
        let status = recover("begin-recovery", operation, fields).await.unwrap();
        assert_eq!(status["stage"], "pending");
        assert!(status["candidate"].is_null());
        if parked { assert_eq!(status["sealed_source"]["through"], through.0); }
        recover("freeze-recovery", operation, vec![]).await.unwrap();
        operation
    };
    let destination_media = activation::HostedDurability::new(
        destination.anchor(),
        activation::commission_storage_namespace(destination_store.as_ref()).await.unwrap(),
        activation::HostedDurability::vault_namespace(destination_keys.enroll_recovery_vault().await.unwrap()),
    ).unwrap();
    let select = async |operation| {
        let order = Operation { predecessor, operation_id: operation };
        if parked {
            let placement = destination_operator.prepare_hosted_recovery_placement(
                DATABASE, source_deployment, "acme", order, &destination, destination_media,
            ).await.unwrap();
            destination_operator.record_hosted_standby(DATABASE, order, &placement, destination_media).await.unwrap();
        }
        destination_operator.prepare_hosted_destination(
            DATABASE, order, &destination, destination_media,
        ).await.unwrap().incarnation()
    };

    let object_args = BTreeMap::from([
        ("--bucket".into(), destination_objects.bucket.clone()),
        ("--region".into(), "us-east-1".into()),
        ("--s3-endpoint".into(), endpoint.clone()),
    ]);
    let stage = |operation: Uuid| {
        let mut args = object_args.clone();
        args.extend([
            ("--database".into(), DATABASE.into()),
            ("--operation-id".into(), operation.to_string()),
            ("--expected-incarnation".into(), predecessor.incarnation.to_string()),
            ("--expected-revision".into(), predecessor.revision.to_string()),
            ("--source-key-vault".into(), path_text(&source_vault)),
            ("--source-journal".into(), path_text(&source_file)),
            ("--source-cell-id".into(), source_cell.to_string()),
            ("--source-bucket".into(), source_objects.bucket.clone()),
            ("--source-region".into(), "us-east-1".into()),
            ("--source-s3-endpoint".into(), endpoint.clone()),
            ("--journal".into(), path_text(&destination_file)),
            ("--key-vault".into(), path_text(&destination_vault)),
        ]);
        if supply_archive {
            args.insert("--archive".into(), path_text(&archive_file));
        }
        Stage::parse(args).unwrap().run_with_authority(&destination_operator)
    };
    let evidence = |candidate: Uuid, receipt: &Path| {
        let mut fields = object_args.clone();
        fields.extend([
            ("--database".into(), DATABASE.into()),
            ("--incarnation".into(), candidate.to_string()),
            ("--authority-id".into(), identity.to_string()),
            ("--cell-id".into(), destination_cell.to_string()),
            ("--journal".into(), path_text(&destination_file)),
            ("--key-vault".into(), path_text(&destination_vault)),
            ("--stage-receipt".into(), path_text(receipt)),
        ]);
        fields
    };
    if let SourceState::Profile { bytes, objects } = source_state {
        let operation = begin(None).await;
        source_cluster.lose(&other_keepers).await.unwrap();
        let start = Instant::now();
        let installed = stage(operation).await.unwrap();
        let stage_ms = start.elapsed().as_secs_f64() * 1000.0;
        let candidate = installed["destination_incarnation"].as_str().unwrap().parse().unwrap();
        assert_eq!(installed["source_lsn"], through.0);
        assert_eq!(installed["source"], json!({"salvage": {"keeper": Uuid::from_u128(survivor.0)}}));
        let stage_receipt = files.path().join("profile-stage.json");
        write_json(&stage_receipt, &installed);
        let mut evidence = evidence(candidate, &stage_receipt);
        let start = Instant::now();
        let held = Acquirer::parse(evidence.clone()).unwrap().run_with_authority(&authority).await.unwrap();
        let acquire_ms = start.elapsed().as_secs_f64() * 1000.0;
        let readback: Readback = serde_json::from_value(held.clone()).unwrap();
        assert!(readback.object_holds_verified);
        assert_eq!(readback.held_versions.len(), objects + 3);
        assert!(readback.lineage.is_some());
        let readback_file = files.path().join("profile-readback.json");
        write_json(&readback_file, &held);
        evidence.extend([
            ("--readback".into(), path_text(&readback_file)),
            ("--attestation-signing-key".into(), path_text(&signing_key)),
        ]);
        let start = Instant::now();
        let attestation = Attester::parse(evidence).unwrap().run_with_authority(&authority).await.unwrap();
        let attest_ms = start.elapsed().as_secs_f64() * 1000.0;
        let proof = files.path().join("profile-proof.json");
        write_json(&proof, &attestation);
        let recorded = recover("record-install", operation, vec![
            "--cell-id".into(), destination_cell.to_string(), "--manifest-sha256".into(),
            installed["manifest_sha256"].as_str().unwrap().to_owned(),
            "--installation-proof".into(), path_text(&proof),
        ]).await.unwrap();
        let published = recover("publish-recovery", operation, vec![]).await.unwrap();
        assert_eq!(published["binding"]["incarnation"], candidate.to_string());
        assert_eq!(published["installation"], recorded["installation"]);
        assert_eq!(published["installation"]["objects_sha256"], json!(readback.digest().unwrap()));
        println!("RECOVERY_PROFILE {}", json!({
            "operation_id": operation, "attachment_bytes": bytes, "attachment_objects": objects,
            "held_provider_objects": readback.held_versions.len() + 1, "stage_ms": stage_ms,
            "acquire_ms": acquire_ms, "attest_ms": attest_ms,
        }));
        broker.abort();
        source_cluster.shutdown().await.unwrap();
        control_cluster.shutdown().await.unwrap();
        destination_cluster.shutdown().await.unwrap();
        destination_io.close_and_wait().await;
        return;
    }
    let abandonment_fields = |candidate: Uuid, vault: &Path| {
        let mut fields = object_args.clone();
        fields.extend([
            ("--authority-socket".into(), path_text(&socket)),
            ("--authority-id".into(), identity.to_string()),
            ("--incarnation".into(), candidate.to_string()),
            ("--journal".into(), path_text(&destination_file)),
            ("--key-vault".into(), path_text(vault)),
        ]);
        fields
    };
    let abandon = |candidate, vault| backup("abandon-object-acquisition", abandonment_fields(candidate, vault));
    let version_body = files.path().join("object-body");
    let republish = async |key: &ObjectKey, version: &PhysicalObjectVersion| {
        fs::write(&version_body, destination_store.get_fresh(key).await.unwrap()).unwrap();
        aws(
            &destination_objects,
            "put-object",
            &["--key", &version.key, "--body", version_body.to_str().unwrap()],
        );
        let newer = destination_store.observe_head(key).await.unwrap().version.unwrap();
        assert_ne!(&newer, version);
        newer
    };

    // Both paths discover their custody from the provider, independently of a local stage receipt.
    let empty_vault = files.path().join("uncommissioned-keys");
    FileKms::create_directory(&empty_vault).unwrap();
    let unused_operation = begin(None).await;
    let unused_candidate = select(unused_operation).await;
    let mut pending = begin(Some(unused_operation)).await;
    let mut fields = abandonment_fields(unused_candidate, &destination_vault);
    fields.extend([
        ("--database".into(), DATABASE.into()),
        ("--expected-incarnation".into(), predecessor.incarnation.to_string()),
        ("--expected-revision".into(), predecessor.revision.to_string()),
        ("--operation-id".into(), unused_operation.to_string()),
        ("--cell-id".into(), destination_cell.to_string()),
    ]);
    let unused_stream = StreamId(unused_candidate.as_u128());
    assert_eq!(destination.head(unused_stream).await, Err(JournalError::NotFound));
    let unused = backup("abandon-object-acquisition", fields.clone()).await.unwrap();
    assert_eq!(unused["journal_retired"], true);
    assert_eq!(unused["generation_destroyed"], true);
    assert!(destination_keys.generation_destroyed(
        rtdb_crypt::Generation { database: unused_candidate, number: 1 },
    ).await.unwrap());
    assert_eq!(backup("abandon-object-acquisition", fields).await.unwrap(), unused);
    assert_eq!(destination.head(unused_stream).await, Err(JournalError::Deleted));
    let installations: &[bool] = if matches!(source_state, SourceState::Reaper | SourceState::ParkedReaper) { &[] } else { &[false, true] };
    for &acquired in installations {
        let operation = pending;
        let candidate = select(operation).await;
        let installed = stage(operation).await.unwrap();
        let receipt = files.path().join("abandoned-stage.json");
        write_json(&receipt, &installed);
        let key_hold: RecoveryKeyHold = serde_json::from_value(installed["key_hold"].clone()).unwrap();
        let target = StreamId(candidate.as_u128());
        let report = if acquired {
            let readback = Acquirer::parse(evidence(candidate, &receipt))
                .unwrap()
                .run_with_authority(&authority)
                .await
                .unwrap();
            Some(serde_json::from_value::<Readback>(readback).unwrap())
        } else {
            None
        };
        assert!(abandon(candidate, &destination_vault).await.is_err());
        destination_keys.require_recovery_key(key_hold).await.unwrap();

        let unrelated = if let Some(report) = &report {
            let checkpoint = ObjectKey::new(&report.checkpoint).unwrap();
            let old = destination_store.observe_head(&checkpoint).await.unwrap().version.unwrap();
            let newer = republish(&checkpoint, &old).await;
            inventory.acquire_legal_hold(&checkpoint, &newer).await.unwrap();
            Some((checkpoint, newer))
        } else {
            None
        };
        pending = begin(Some(operation)).await;
        assert!(abandon(candidate, &empty_vault).await.is_err());
        destination_keys.require_recovery_key(key_hold).await.unwrap();
        fs::remove_file(&receipt).unwrap();
        let retired = abandon(candidate, &destination_vault).await.unwrap();
        assert_eq!(abandon(candidate, &destination_vault).await.unwrap(), retired);
        assert_eq!(retired["incarnation"], candidate.to_string());
        assert_eq!(destination.head(target).await, Err(rtdb_stream_journal::JournalError::Deleted));
        assert_eq!(retired["journal_retired"], true);
        assert_eq!(retired["generation_destroyed"], true);
        assert!(destination_keys.require_recovery_key(key_hold).await.is_err());
        assert!(destination_keys.generation_destroyed(key_hold.generation).await.unwrap());
        assert!(destination_keys.create(key_hold.generation).await.is_err());

        if let Some(report) = report {
            let held = report
                .held_versions
                .iter()
                .chain(report.lineage.iter().map(|lineage| &lineage.version));
            assert_eq!(
                retired["retired_versions"],
                report.held_versions.len() + report.lineage.iter().count()
            );
            for version in held {
                assert!(inventory.exact_retirement_absent(&object_key(version), version).await.unwrap());
            }
            let (checkpoint, unrelated) = unrelated.unwrap();
            inventory.require_held(&checkpoint, &unrelated).await.unwrap();
        } else {
            assert_eq!(retired["objects_purged"], true);
            assert!(
                inventory
                    .is_empty(&ObjectKey::new(format!("db/{candidate}")).unwrap())
                    .await
                    .unwrap()
            );
            assert!(
                inventory
                    .is_empty(&ObjectKey::new(format!("~rtdb-v1/{}/keys", candidate.simple())).unwrap())
                    .await
                    .unwrap()
            );
        }
    }

    let operation = pending;
    let sealed = source.archive(source_stream, through).await.unwrap().cut();
    for &keeper in &keepers {
        source_cluster.stop(keeper).await.unwrap();
    }
    source_cluster.heal();
    if matches!(source_state, SourceState::CurrentSurvivor | SourceState::OlderSurvivor) {
        source_cluster.restart(survivor).await.unwrap();
    }
    if let Some(earlier) = earlier {
        assert!(earlier < through);
        let io = IoRegion::new();
        let objects = source_objects.open(&prefix, &BTreeMap::new(), io.clone()).await.unwrap();
        let salvage = SalvageSource {
            journal: &source, stream: source_stream, database: predecessor.incarnation,
            activation_scope: Some(ActivationScope::for_cell(identity, DATABASE, Some(source_cell)).unwrap()),
            kms: Arc::new(FileKms::open(&source_vault, || SystemClock.now().0).unwrap()), store: objects.as_ref(),
        };
        let older = rtdb_db::SalvagedBackup::collect(&salvage, Lsn(0)).await.unwrap();
        assert_eq!(older.cut().end(), earlier);
        assert_eq!(older.keeper().keeper(), survivor);
        io.close_and_wait().await;
    }
    if matches!(source_state, SourceState::Reaper | SourceState::ParkedReaper) {
        let pending = recover("recovery-status", operation, vec![]).await.unwrap();
        assert!(pending["candidate"].is_null());
        if parked { select(operation).await; }
        broker.abort();
        assert!(broker.await.unwrap_err().is_cancelled());
        let recovery_config = files.path().join("reaper.json");
        write_json(&recovery_config, &json!({
            "activation_broker": broker_config,
            "source_cell": source_cell,
            "destination_cell": destination_cell,
            "source_journal": source_file,
            "source_key_vault": source_vault,
            "source_objects": source_objects,
            "attester_journal": destination_file,
            "attestation_signing_key": signing_key,
            "archives": { (operation.to_string()): archive_file },
        }));
        let reaper = crate::multi::HostedRecovery::read(
            &recovery_config, &crate::config::JournalFile::read(&destination_file).unwrap(),
            &destination_vault, &destination_objects,
        ).await.unwrap();
        let mut after = crate::multi::HostedRecoveryCursor::default();
        let unrelated = ActivationAuthority::connect_reader(&control_binding, Uuid::new_v4()).await.unwrap();
        let error = reaper.advance_batch(&unrelated, &mut after, |_, _| async { Ok(true) }, |_, _| async { Ok(()) }).await.unwrap_err();
        assert_eq!(error.code, "rtdb/activation-broker-configuration");
        let operator = ActivationAuthority::hosted_operator_fixture(&control_binding, identity, destination_cell).await.unwrap();
        let route = crate::multi::activation::recovery_work::RecoveryRoute { source_custody_cell: source_cell, destination_custody_cell: destination_cell };
        let operation = crate::multi::activation::recovery::Operation { predecessor, operation_id: operation };
        let attempted = std::sync::atomic::AtomicBool::new(false);
        let attempted_first_pass = &attempted;
        let reader = &authority;
        let can_install = |name, order| async move {
            assert_eq!(name, DATABASE);
            assert_eq!(order, operation);
            Ok(true)
        };
        let fail_directory_update = |name, binding: Binding| async move {
            assert_eq!(name, DATABASE);
            let crate::multi::activation::recovery::Status::Published { binding: published, .. } =
                reader.recovery_status(DATABASE, operation).await.unwrap()
            else { panic!("the directory update must follow publication"); };
            assert_eq!(binding, published);
            assert_eq!(binding.revision, predecessor.revision + 1);
            attempted_first_pass.store(true, std::sync::atomic::Ordering::Relaxed);
            Err(Anomaly::incorrect("test/checkpoint-rearm", "Injected checkpoint rearm failure"))
        };
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                let pass = reaper.advance_batch(&operator, &mut after, can_install, fail_directory_update).await.unwrap();
                if pass.published == 1 {
                    assert!(pass.deferred);
                    assert_eq!(pass.acknowledged, 0);
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }).await.unwrap();
        assert!(attempted.load(std::sync::atomic::Ordering::Relaxed));
        let published = serde_json::to_value(authority.recovery_status(DATABASE, operation).await.unwrap()).unwrap();
        assert_eq!(published["stage"], "published");
        let candidate: Uuid = serde_json::from_value(published["binding"]["incarnation"].clone()).unwrap();
        assert_ne!(candidate, predecessor.incarnation);
        assert_eq!(authority.hosted_recovery_work(route, &mut crate::multi::HostedRecoveryCursor::default()).await.unwrap().len(), 1);
        let retry = reaper.advance_batch(
            &operator, &mut after, |_, _| async { panic!("a directory retry must reuse the published binding") },
            |name, binding| async move {
                assert_eq!(name, DATABASE);
                assert_eq!(binding.incarnation, candidate);
                assert_eq!(binding.revision, predecessor.revision + 1);
                Ok(())
            },
        ).await.unwrap();
        assert_eq!((retry.published, retry.acknowledged), (0, 1));
        assert!(!retry.deferred);
        assert!(authority.hosted_recovery_work(route, &mut crate::multi::HostedRecoveryCursor::default()).await.unwrap().is_empty());
        assert_eq!(serde_json::to_value(authority.recovery_status(DATABASE, operation).await.unwrap()).unwrap(), published);
        assert_eq!(published["installation"]["source"], "backup");
        assert_eq!(published["installation"]["source_cut"]["lsn"], through.0);
        let target = StreamId(candidate.as_u128());
        assert!(destination.head(target).await.unwrap().0 > 1);
        if parked {
            let objects = activation::read_storage_namespace(destination_store.as_ref()).await.unwrap().unwrap();
            let key_namespace = HostedDurability::vault_namespace(destination_keys.recovery_vault_identity().await.unwrap());
            let durability = HostedDurability::new(destination.anchor(), objects, key_namespace).unwrap();
            let reopened = operator.serving_application(DATABASE, destination.anchor()).await.unwrap().unwrap();
            reopened.require_commissioned_namespaces(objects, key_namespace).unwrap();
            assert!(reopened.require_commissioned_namespaces(objects, [3; 32]).is_err());
            let order = HostedParkOrder {
                operation_id: Uuid::new_v4(), binding: reopened.binding, cell: destination_cell, serving_epoch: 0,
            };
            let cut = operator.park_hosted(DATABASE, source_deployment, "acme", order, &destination, durability).await.unwrap();
            assert_eq!(cut.stream, target);
            let compute_cell = Uuid::new_v4();
            let compute = ActivationAuthority::hosted_operator_fixture(&control_binding, identity, compute_cell).await.unwrap();
            let wake = HostedWakeOrder { attempt: std::num::NonZeroU64::MIN, operation_id: Uuid::new_v4(), park: order, cell: compute_cell };
            let wrong_vault = HostedDurability::new(destination.anchor(), objects, [3; 32]).unwrap();
            assert!(compute.wake_hosted(DATABASE, source_deployment, "acme", wake, &destination, wrong_vault).await.is_err());
            assert_eq!(compute.wake_hosted(DATABASE, source_deployment, "acme", wake, &destination, durability).await.unwrap(), 1);
            assert!(operator.serving_application(DATABASE, destination.anchor()).await.unwrap().is_none());
            let awakened = compute.serving_application(DATABASE, destination.anchor()).await.unwrap().unwrap();
            assert_eq!((awakened.binding, awakened.stream, awakened.custody_cell), (reopened.binding, target, Some(destination_cell)));
        }
        source_cluster.shutdown().await.unwrap();
        control_cluster.shutdown().await.unwrap();
        destination_cluster.shutdown().await.unwrap();
        destination_io.close_and_wait().await;
        return;
    }
    let candidate = select(operation).await;
    let installed = stage(operation).await.unwrap();
    let provenance = if supply_archive { json!("backup") } else { json!({"salvage": {"keeper": Uuid::from_u128(survivor.0)}}) };
    assert_eq!(installed["source"], provenance);
    assert_eq!(installed["source_lsn"], through.0);
    if let Some(exported_manifest) = exported_manifest {
        assert_eq!(installed["manifest_sha256"], exported_manifest);
    }
    assert_eq!(installed["destination_incarnation"], candidate.to_string());
    let target = StreamId(candidate.as_u128());
    let destination_head = destination.head(target).await.unwrap();

    if supply_archive {
        fs::remove_file(&archive_file).unwrap();
    } else {
        for &keeper in &other_keepers {
            source_cluster.restart(keeper).await.unwrap();
        }
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                match source.delete(source_stream).await {
                    Ok(()) | Err(JournalError::Deleted) => break,
                    Err(JournalError::Unavailable) => tokio::time::sleep(Duration::from_millis(50)).await,
                    Err(error) => panic!("source retirement failed: {error}"),
                }
            }
        }).await.unwrap();
        assert_eq!(source.head(source_stream).await, Err(rtdb_stream_journal::JournalError::Deleted));
    }
    assert_eq!(stage(operation).await.unwrap(), installed);
    assert_eq!(destination.head(target).await.unwrap(), destination_head);
    fs::remove_dir_all(&source_vault).unwrap();

    let stage_receipt = files.path().join("stage.json");
    write_json(&stage_receipt, &installed);
    let evidence = evidence(candidate, &stage_receipt);
    let acquire = || Acquirer::parse(evidence.clone()).unwrap().run_with_authority(&authority);
    let observed = acquire().await.unwrap();
    assert_eq!(observed["archive_sha256"], installed["manifest_sha256"]);
    assert_eq!(observed["object_holds_verified"], true);
    assert_eq!(observed["hold"]["id"], operation.to_string());
    let report: Readback = serde_json::from_value(observed.clone()).unwrap();
    let readback = files.path().join("readback.json");
    write_json(&readback, &observed);
    let attest = |readback: &Path| {
        let mut fields = evidence.clone();
        fields.extend([
            ("--readback".into(), path_text(readback)),
            ("--attestation-signing-key".into(), path_text(&signing_key)),
        ]);
        Attester::parse(fields).unwrap().run_with_authority(&authority)
    };
    let rejected = files.path().join("different-readback.json");
    let mut substituted = observed.clone();
    substituted["held_versions"][0]["version"] = json!("unrelated-version");
    write_json(&rejected, &substituted);
    assert_eq!(attest(&rejected).await.unwrap_err().code, "rtdb/backup-object-acquisition");

    // Saved versions still verify after the serving name points at identical bytes in another version.
    let checkpoint = ObjectKey::new(&report.checkpoint).unwrap();
    let original = destination_store.observe_head(&checkpoint).await.unwrap().version.unwrap();
    let newer = republish(&checkpoint, &original).await;
    let mut saved = evidence.clone();
    saved.insert("--readback".into(), path_text(&readback));
    assert_eq!(Verifier::parse(saved).unwrap().run().await.unwrap(), observed);
    assert_eq!(acquire().await.unwrap(), observed);
    assert!(attest(&readback).await.is_err());
    assert_eq!(
        inventory.retire_observed_version(&checkpoint, &newer).await.unwrap_err().code,
        "rtdb.s3/version-inventory",
    );
    // Withdraw the fixture's injected version as a provider operator.
    aws(
        &destination_objects,
        "delete-object",
        &["--key", &newer.key, "--version-id", &newer.version],
    );
    assert_eq!(destination_store.observe_head(&checkpoint).await.unwrap().version, Some(original));

    let attestation = attest(&readback).await.unwrap();
    assert_eq!(attestation["evidence"]["source"], provenance);
    assert_eq!(attestation["evidence"]["signed_source"]["stream"], stream_to_text(source_stream));
    assert_eq!(
        attestation["evidence"]["signed_installation_anchor"]["stream"],
        stream_to_text(target)
    );
    assert_eq!(attestation["evidence"]["objects_sha256"], json!(report.digest().unwrap()));
    let proof = files.path().join("installation-proof.json");
    let manifest = installed["manifest_sha256"].as_str().unwrap().to_owned();
    let record = || recover(
        "record-install",
        operation,
        vec![
            "--cell-id".into(),
            destination_cell.to_string(),
            "--manifest-sha256".into(),
            manifest.clone(),
            "--installation-proof".into(),
            path_text(&proof),
        ],
    );
    let mut tampered = attestation.clone();
    tampered["evidence"]["source"] = json!({"salvage": {"keeper": Uuid::new_v4()}});
    write_json(&proof, &tampered);
    assert!(record().await.is_err());
    write_json(&proof, &attestation);
    let recorded = record().await.unwrap();
    assert_eq!(recorded["stage"], "pending");
    assert_eq!(recorded["installation"]["source"], provenance);

    let inclusion = || {
        let mut args = object_args.clone();
        args.extend([
            ("--database".into(), DATABASE.into()),
            ("--authority-id".into(), identity.to_string()),
            ("--authority-journal".into(), path_text(&control_profile)),
            ("--expected-incarnation".into(), predecessor.incarnation.to_string()),
            ("--expected-revision".into(), predecessor.revision.to_string()),
            ("--application-anchor".into(), path_text(&source_cluster.anchor_file())),
            ("--application-stream".into(), stream_to_text(source_stream)),
            ("--position".into(), through.0.to_string()),
        ]);
        backup("lineage-inclusion-held", args)
    };
    assert_eq!(inclusion().await.unwrap_err().code, "rtdb/held-lineage-proof-unavailable");
    let published = recover("publish-recovery", operation, vec![]).await.unwrap();
    assert_eq!(published["binding"]["incarnation"], candidate.to_string());
    assert_eq!(published["installation"], recorded["installation"]);
    assert_eq!(recover("publish-recovery", operation, vec![]).await.unwrap(), published);
    let archived = authority.commissioned_hosted_application(
        DATABASE, predecessor.incarnation, source_cell, &source_binding.anchor,
    ).await.unwrap();
    assert_eq!(archived.binding, predecessor);
    assert_eq!(archived.stream, source_stream);
    assert!(authority.commissioned_hosted_application(
        DATABASE, predecessor.incarnation, destination_cell, &source_binding.anchor,
    ).await.is_err());
    let inclusion_proof = inclusion().await.unwrap();
    let included: rtdb_stream_journal::HistoryInclusion = serde_json::from_value(inclusion_proof.clone()).unwrap();
    assert!(included.cut().same_prefix(&sealed));
    assert_eq!(included.verify(source.anchor()).unwrap().at, through);

    let release_objects = |readback: &Path| {
        let mut args = object_args.clone();
        args.extend([
            ("--readback".into(), path_text(readback)),
            ("--installation-proof".into(), path_text(&proof)),
            ("--authority-socket".into(), path_text(&socket)),
        ]);
        backup("release-object-holds", args)
    };
    let release_key = || {
        ActivationOptions::parse(
            [
                "release-recovery-key".into(),
                DATABASE.into(),
                "--authority-id".into(),
                identity.to_string(),
                "--authority-journal".into(),
                path_text(&control_profile),
                "--installation-proof".into(),
                path_text(&proof),
                "--key-vault".into(),
                path_text(&destination_vault),
                "--journal".into(),
                path_text(&destination_file),
            ]
            .into_iter(),
        )
        .unwrap()
        .run(SYNC)
    };
    assert!(abandon(candidate, &destination_vault).await.is_err());
    assert!(release_objects(&rejected).await.is_err());
    assert_eq!(
        release_objects(&readback).await.unwrap_err().code,
        "rtdb/activation-custody-replacement"
    );
    assert_eq!(release_key().await.unwrap_err().code, "rtdb/activation-custody-replacement");

    let scope = ActivationScope::for_cell(identity, DATABASE, Some(destination_cell)).unwrap();
    let binding = authority.binding(DATABASE).await.unwrap();
    assert_eq!(binding.incarnation, candidate);
    let serving = authority
        .serving_authority_for_cell(DATABASE, binding, Some(destination_cell))
        .unwrap();
    let mut database = MultiDatabase::new(
        MultiOptions {
            database: candidate,
            stream: target,
            node: Ipv4Addr::LOCALHOST.into(),
            lease_micros: WRITER_LEASE_MICROS,
            drift_micros: CLOCK_DRIFT_MICROS,
        },
        destination.clone(),
        destination_store.clone(),
        destination_keys.clone(),
        Arc::new(|| SystemClock.now()),
    )
    .unwrap()
    .with_history_journal(destination.clone())
    .with_activation_scope(scope)
    .unwrap()
    .with_serving_authority(serving);
    let held: HoldRef = report.hold.unwrap();
    let key_hold = report.key_hold.unwrap();
    acquire_writer(&mut database).await.unwrap();
    assert_eq!(database.checkpoint(Vec::new()).await.unwrap_err().code, "rtdb/journal-held");
    assert!(database.release_journal_hold(*operation.as_bytes()).await.unwrap());
    assert_eq!(
        release_objects(&readback).await.unwrap_err().code,
        "rtdb/activation-custody-replacement"
    );
    assert_eq!(release_key().await.unwrap_err().code, "rtdb/activation-custody-replacement");
    for version in &report.held_versions {
        inventory.require_held(&object_key(version), version).await.unwrap();
    }
    destination_keys.require_recovery_key(key_hold).await.unwrap();

    database.checkpoint(Vec::new()).await.unwrap();
    database.shutdown_writer().await.unwrap();
    let floor = match destination.read(target, held.checkpoint.at, 1, Duration::ZERO).await {
        Ok(page) => page.floor,
        Err(rtdb_stream_journal::JournalError::Trimmed { floor }) => floor,
        Err(error) => panic!("cannot verify the replacement checkpoint: {error:?}"),
    };
    assert!(held.released(floor));
    let released = release_objects(&readback).await.unwrap();
    assert_eq!(released["released_versions"], report.held_versions.len());
    assert_eq!(release_objects(&readback).await.unwrap(), released);
    let key_released = release_key().await.unwrap();
    assert_eq!(key_released["released"]["operation"], operation.to_string());
    assert_eq!(release_key().await.unwrap(), key_released);
    for version in &report.held_versions {
        let status = aws(
            &destination_objects,
            "get-object-legal-hold",
            &["--key", &version.key, "--version-id", &version.version],
        );
        assert_eq!(status["LegalHold"]["Status"], "OFF");
    }
    let lineage = report.lineage.unwrap();
    let lineage_key = object_key(&lineage.version);
    inventory.require_held(&lineage_key, &lineage.version).await.unwrap();
    assert_eq!(inclusion().await.unwrap(), inclusion_proof);

    fs::write(&version_body, b"changed lineage").unwrap();
    let altered = aws(
        &destination_objects,
        "put-object",
        &["--key", &lineage.version.key, "--body", version_body.to_str().unwrap()],
    );
    let altered = altered["VersionId"].as_str().unwrap();
    assert_ne!(altered, lineage.version.version.as_str());
    assert_eq!(inclusion().await.unwrap(), inclusion_proof);
    aws(
        &destination_objects,
        "delete-object",
        &["--key", &lineage.version.key, "--version-id", altered],
    );

    inventory.release_legal_hold(&lineage_key, &lineage.version).await.unwrap();
    let unheld = inclusion().await;
    inventory.acquire_legal_hold(&lineage_key, &lineage.version).await.unwrap();
    assert_eq!(unheld.unwrap_err().code, "rtdb.s3/version-inventory");
    assert_eq!(inclusion().await.unwrap(), inclusion_proof);

    broker.abort();
    assert!(broker.await.unwrap_err().is_cancelled());
    // A missing completion receipt can be replayed from the retained authorization.
    let completion = format!("multi/recovery-custody/{identity}/{candidate}/released");
    aws(&destination_objects, "delete-object", &["--key", &completion]);
    assert_eq!(release_objects(&readback).await.unwrap(), released);
    drop(database);
    drop(destination_store);
    destination_io.close_and_wait().await;
    source_cluster.shutdown().await.unwrap();
    destination_cluster.shutdown().await.unwrap();
    control_cluster.shutdown().await.unwrap();
}
