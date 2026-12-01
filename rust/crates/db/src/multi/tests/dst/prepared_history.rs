use std::{
    collections::BTreeSet,
    env, fs,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicI64, Ordering},
    },
    time::Duration,
};

use bytes::Bytes;
use rtdb_crypt::{FileKms, Generation, Kms};
use rtdb_format::journal::ObjectId;
use rtdb_index::branches::BranchIndex;
use rtdb_lineage::ApplicationStream;
use rtdb_store::{LocalStore, ObjectKey, ObjectStore, read_file, read_fresh_manifest};
use rtdb_stream_journal::{Epoch, Journal, JournalError, Lsn, StreamId, StreamJournal, testing};
use rtdb_types::{
    Anomaly, Timestamp, dst_trace,
    rtdb_v1::{At, Layer, MAIN_BRANCH},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

mod evidence;
use evidence::{Mode, ObjectReads, Observation as RecoveryObservation, RecoveryRecord};

use super::super::{backup_database, backup_options};
use super::{
    DATABASE, ExpectedReceipt, Layout, Model, Mutation, READER, SIGNED_PRINCIPALS, check_chosen_request,
    check_receipt, check_replay, env_integer, expected_receipt, index_pages, live, mix, oracle, transaction,
};
use crate::multi::{
    MultiDatabase, PortableBackup, PreparedBackupFiles, PreparedReplaySource, RecoveryBackup, Role,
    SalvageEvidence, SalvageSource, StoreVersionHold, StoreVersionHoldReply, StoreVersionHoldRequest,
    VerifiedBackup, backup::signed_cut,
};

const DESTINATION: Uuid = Uuid::from_u128(0xB4C4_0F);
const BINDING: [u8; 32] = [41; 32];
const SEEDS: u64 = 16;
const LINEAGE: &[u8] = b"chosen immutable source prefix";
const KEYS: [&str; 8] =
    ["model/a", "model/b", "model/c", "model/d", "model/j", "model/z", "outside/x", "outside/y"];

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
enum Route {
    Prepared,
    ForeignSeal,
    ConflictingRoot,
    MovedFloor,
    HoldTail,
    FileClosure,
    MissingFile,
    ChangedFile,
}

impl Route {
    const ALL: [Self; 8] = [
        Self::Prepared,
        Self::ForeignSeal,
        Self::ConflictingRoot,
        Self::MovedFloor,
        Self::HoldTail,
        Self::FileClosure,
        Self::MissingFile,
        Self::ChangedFile,
    ];

    fn needs_file(self) -> bool {
        matches!(self, Self::FileClosure | Self::MissingFile | Self::ChangedFile)
    }

    fn advances_floor(self) -> bool {
        self == Self::MovedFloor || self.needs_file()
    }

    fn fallback(self) -> bool {
        self == Self::HoldTail || self.advances_floor()
    }

    fn file_error(self) -> Option<&'static str> {
        match self {
            Self::MissingFile => Some("rtdb.storage/missing-object"),
            Self::ChangedFile => Some("rtdb.store/object-digest"),
            Self::Prepared
            | Self::ForeignSeal
            | Self::ConflictingRoot
            | Self::MovedFloor
            | Self::HoldTail
            | Self::FileClosure => None,
        }
    }
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Step {
    mutations: Vec<Mutation>,
    delay: u8,
    read_cut: usize,
    layout: Layout,
    point: String,
    retry_cut: usize,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Schedule {
    schema_version: u8,
    seed: u64,
    route: Route,
    stopped: Option<usize>,
    conflict_cut: usize,
    steps: Vec<Step>,
}

impl Schedule {
    fn from_seed(seed: u64) -> Self {
        let shape = mix(seed ^ 0x7772_6974_6573) as usize;
        let count = 6 + shape % 5;
        let empty = shape.rotate_left(7) % count;
        let steps = (0..count)
            .map(|step| {
                let at = step as u64;
                let data = mix(seed ^ 0x6461_7461_u64.wrapping_mul(at + 1));
                let reads = mix(seed ^ 0x7265_6164_u64.wrapping_mul(at + 1));
                let retries = mix(seed ^ 0x7265_7472_u64.wrapping_mul(at + 1));
                let clock = mix(seed ^ 0x7469_6d65_u64.wrapping_mul(at + 1));
                let hot = (data as usize) % KEYS.len();
                let cold = (hot + 1 + ((data >> 16) as usize) % (KEYS.len() - 1)) % KEYS.len();
                let mut mutations = Vec::new();
                if step != empty {
                    mutations.push(Mutation {
                        key: KEYS[hot].to_owned(),
                        value: (data & 8 != 0).then(|| format!("{data:016x}")),
                    });
                    if data & 16 != 0 {
                        mutations.push(Mutation {
                            key: KEYS[cold].to_owned(),
                            value: Some(format!("{:016x}", !data)),
                        });
                    }
                    mutations.sort_by(|left, right| left.key.cmp(&right.key));
                }
                Step {
                    mutations,
                    delay: if clock % 5 == 0 { 53 } else { 2 + (clock % 7) as u8 },
                    read_cut: (reads >> 3) as usize % (step + 3),
                    layout: Layout::from_seed(reads),
                    point: KEYS[(reads >> 9) as usize % KEYS.len()].to_owned(),
                    retry_cut: retries as usize % (step + 3),
                }
            })
            .collect();
        Self {
            schema_version: 1,
            seed,
            route: Route::ALL[(seed % 8) as usize],
            stopped: ((seed / 8) % 2 == 1).then(|| (mix(seed ^ 0x6b65_6570) % 3) as usize),
            conflict_cut: (mix(seed ^ 0x636f_6e66) % 2) as usize,
            steps,
        }
    }
}

#[derive(Serialize)]
struct Observation<'a> {
    seq: usize,
    event: &'static str,
    position: u64,
    detail: &'a str,
}

struct Trace<'a> {
    schedule: &'a Schedule,
    events: Vec<(&'static str, Lsn, String)>,
}

impl Trace<'_> {
    fn record(&mut self, event: &'static str, position: Lsn, detail: impl Into<String>) {
        self.events.push((event, position, detail.into()));
    }

    fn contents(&self) -> String {
        self.events.iter().enumerate().fold(String::new(), |mut lines, (index, (event, at, detail))| {
            let mark = Observation { seq: index + 1, event, position: at.0, detail };
            lines.push_str(&serde_json::to_string(&mark).unwrap());
            lines.push('\n');
            lines
        })
    }

    fn write(&self, label: &str) -> std::io::Result<()> {
        if let Some(dir) = env::var_os("RTDB_DST_ARTIFACTS") {
            let dir = Path::new(&dir);
            fs::create_dir_all(dir)?;
            let name = format!("rtdb-prepared-history-{}-{label}", self.schedule.seed);
            fs::write(dir.join(format!("{name}.schedule.json")), serde_json::to_vec_pretty(self.schedule)?)?;
            fs::write(dir.join(format!("{name}.jsonl")), self.contents())?;
        }
        Ok(())
    }
}

impl Drop for Trace<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!(
                "RTDB prepared history seed {} reached these decisions:\n{}",
                self.schedule.seed,
                self.contents()
            );
            if let Err(error) = self.write("failure") {
                eprintln!("Could not save the prepared history failure: {error}");
            }
        }
    }
}

struct Cut {
    receipt: ExpectedReceipt,
    payload_sha256: [u8; 32],
    model: Model,
    mutations: Vec<Mutation>,
}

impl Cut {
    fn at(&self) -> Lsn {
        Lsn(self.receipt.cut.basis.position())
    }

    fn check(&self, index: &BranchIndex, layout: Layout, key: &str) {
        let at = At::Exactly(self.receipt.cut.basis);
        let view = index.view(MAIN_BRANCH, at, Layer::Merged, index.head().system_time).unwrap();
        assert_eq!(view.cut(), self.receipt.cut);
        assert_eq!(view.store_value(key.as_bytes()).unwrap(), self.model.value(key.as_bytes()), "point {key}");
        let expected = self.model.pages(self.receipt.cut, layout);
        let actual = index_pages(index, at, layout);
        assert_eq!(oracle::check_pages(&actual, &expected), Ok(()), "{layout:?} at {}", self.at().0);
    }
}

async fn commit(
    writer: &mut MultiDatabase,
    journal: &StreamJournal,
    stream: StreamId,
    time: u64,
    cuts: &mut Vec<Cut>,
    mutations: Vec<Mutation>,
) {
    let key = cuts.len() as u8 + 1;
    let receipt = expected_receipt(journal, stream, key, time).await;
    let request = transaction(key, &mutations);
    check_receipt(receipt, &writer.transact(&request).await.unwrap(), false);
    let at = Lsn(receipt.cut.basis.position());
    let observed = journal.read(stream, at, 1, Duration::ZERO).await.unwrap();
    let [(position, bytes)] = observed.records.as_slice() else { panic!("chosen record missing") };
    assert_eq!(*position, at);
    check_chosen_request(&writer.stream, at, bytes, receipt, &request).await;
    let payload_sha256 = Sha256::digest(bytes).into();
    let mut model = cuts.last().map(|cut| cut.model.clone()).unwrap_or_default();
    model.commit(receipt, &mutations);
    cuts.push(Cut { receipt, payload_sha256, model, mutations });
}

async fn retain(writer: &mut MultiDatabase, cut: &Cut) -> StoreVersionHold {
    let request = StoreVersionHoldRequest::Retain {
        basis: cut.receipt.cut.basis,
        expires_at: Timestamp(10_000),
        change_history: true,
    };
    let StoreVersionHoldReply::Held(hold) = writer.store_version_hold(READER, request).await.unwrap() else {
        panic!("Store history hold was not admitted")
    };
    assert_eq!(hold.key.basis, cut.receipt.cut.basis);
    hold
}

fn new_keys(path: &Path) -> Arc<FileKms> {
    FileKms::create_directory(path).unwrap();
    Arc::new(FileKms::open(path, || 10).unwrap())
}

fn selected_error<T>(result: Result<T, Anomaly>, code: &str) {
    match result {
        Err(error) => assert_eq!(error.code, code, "{error}"),
        Ok(_) => panic!("the operation did not refuse with {code}"),
    }
}

async fn check_archive(backup: &VerifiedBackup, cuts: &[Cut], through: Lsn) {
    let latest = cuts.last().unwrap();
    assert_eq!(backup.source_lsn(), through);
    assert_eq!(backup.source_basis(), latest.receipt.cut.basis);
    assert_eq!(backup.source_system_time(), latest.receipt.cut.system_time);
    for cut in cuts {
        check_receipt(cut.receipt, &backup.source_receipt(&[cut.receipt.key; 16]).await.unwrap(), true);
        for layout in [Layout::Values, Layout::Reverse, Layout::KeysOnly, Layout::Slices] {
            cut.check(backup.source_index(), layout, KEYS[usize::from(cut.receipt.key) % KEYS.len()]);
        }
    }
    selected_error(backup.source_receipt(&[250; 16]).await, "rtdb/unknown-transaction");
}

async fn wait_for_core(
    journal: &StreamJournal,
    stream: StreamId,
    at: Lsn,
    expected: usize,
) -> (Vec<String>, [u8; 32]) {
    tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            let survivors = journal.survivors(stream).await.unwrap();
            if survivors.len() == expected && survivors.iter().all(|member| member.end() == at) {
                let expected_root = survivors[0].cut().root();
                let mut ids = Vec::new();
                for member in survivors {
                    member.cut().verify(journal.anchor()).unwrap();
                    assert_eq!(member.cut().root(), expected_root);
                    ids.push(format!("{:032x}", member.keeper().keeper().0));
                }
                ids.sort_unstable();
                assert!(ids.windows(2).all(|pair| pair[0] != pair[1]));
                return (ids, expected_root);
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the eligible core did not persist its certified cut")
}

async fn prove_foreign_seal(
    journal: &StreamJournal,
    keepers: &testing::Cluster,
    end: Lsn,
) -> rtdb_lineage::SignedApplicationCut {
    let foreign = journal.create(testing::genesis(keepers, 10)).await.unwrap();
    journal.seal(foreign, Epoch(1)).await.unwrap();
    journal
        .append(
            foreign,
            Epoch(1),
            Lsn(1),
            vec![Bytes::from_static(b"separate certified source"); end.0 as usize],
        )
        .await
        .unwrap();
    let cut = journal.close(foreign).await.unwrap();
    cut.verify(journal.anchor()).unwrap();
    assert_eq!(cut.end(), end);
    signed_cut(&cut)
}

async fn install_file(
    keepers: &testing::Cluster,
    journal: &Arc<StreamJournal>,
    store: Arc<LocalStore>,
    keys: Arc<FileKms>,
    clock: Arc<AtomicI64>,
    verified: VerifiedBackup,
    source_file: ObjectId,
    body: &[u8],
    latest: &Cut,
) -> ObjectId {
    let stream = journal.create(testing::genesis(keepers, 12)).await.unwrap();
    let open = |node| {
        let clock = clock.clone();
        backup_database(
            backup_options(DESTINATION, stream, node),
            journal,
            store.clone(),
            keys.clone(),
            Arc::new(move || Timestamp(clock.load(Ordering::SeqCst))),
        )
    };
    let mut target = open(2);
    target.create().await.unwrap();
    assert_eq!(target.tick(&live(2)).await.unwrap(), Role::Writer(Epoch(1)));
    let installed = target.install_portable_backup(verified).await.unwrap();
    assert_eq!(installed.source_basis(), latest.receipt.cut.basis);
    target.shutdown_writer().await.unwrap();
    drop(target);

    let mut reader = open(3);
    assert_eq!(reader.installed_backup().await.unwrap(), Some(installed));
    let relocated = reader.installed_backup_file_relocations().await.unwrap();
    let [file] = relocated.as_slice() else { panic!("expected exactly one reachable attachment") };
    assert_eq!(file.source_file, source_file);
    assert_eq!(file.destination_file.database, DESTINATION);
    assert_ne!(file.destination_file, source_file);
    let reopened_store = LocalStore::open(store.root()).unwrap();
    assert_eq!(
        read_file(&reopened_store, keys.as_ref(), file.destination_file).await.unwrap().bytes.as_slice(),
        body
    );
    reopened_store.close_and_wait().await;
    let index = reader.fresh_index().await.unwrap();
    let view = index.view(MAIN_BRANCH, At::Latest, Layer::Merged, index.head().system_time).unwrap();
    for key in KEYS {
        assert_eq!(
            view.store_value(key.as_bytes()).unwrap(),
            latest.model.value(key.as_bytes()),
            "restored point {key}"
        );
    }
    file.destination_file
}

fn write_artifact(seed: u64, name: &str, data: &[u8]) {
    if !matches!(name, "archive" | "anchor") && !matches!(seed, 0 | 5 | 8 | 12 | 13 | 14) {
        return;
    }
    if let Some(directory) = env::var_os("RTDB_DST_ARTIFACTS") {
        let directory = Path::new(&directory);
        fs::create_dir_all(directory).unwrap();
        fs::write(directory.join(format!("rtdb-prepared-history-{seed}.{name}")), data).unwrap();
    }
}

async fn run(trace: &mut Trace<'_>) -> bool {
    let schedule = trace.schedule;
    let mut keepers = testing::Cluster::in_memory(testing::Options::new(SIGNED_PRINCIPALS).seed(schedule.seed))
        .await
        .unwrap();
    let journal = Arc::new(StreamJournal::for_cluster(&keepers, SIGNED_PRINCIPALS[2]).unwrap());
    let writer_journal = Arc::new(StreamJournal::for_cluster(&keepers, SIGNED_PRINCIPALS[0]).unwrap());
    let stream = writer_journal.create(testing::genesis(&keepers, 1)).await.unwrap();
    let directory = tempfile::tempdir().unwrap();
    let source_path = directory.path().join("source");
    let destination_path = directory.path().join("destination");
    let source_store = Arc::new(LocalStore::open(&source_path).unwrap());
    let destination_store = Arc::new(LocalStore::open(&destination_path).unwrap());
    let source_keys = new_keys(&directory.path().join("source-keys"));
    let destination_keys = new_keys(&directory.path().join("destination-keys"));
    let mut options = backup_options(DATABASE, stream, 1);
    options.lease_micros = 1000;
    let clock = Arc::new(AtomicI64::new(10));
    let writer_clock = clock.clone();
    let mut writer = backup_database(
        options,
        &writer_journal,
        source_store.clone(),
        source_keys.clone(),
        Arc::new(move || Timestamp(writer_clock.load(Ordering::SeqCst))),
    );
    writer.create().await.unwrap();
    assert_eq!(writer.tick(&live(1)).await.unwrap(), Role::Writer(Epoch(1)));

    let generation = Generation { database: DESTINATION, number: 1 };
    destination_keys.create(generation).await.unwrap();
    let prepared =
        PreparedBackupFiles { store: &(destination_store.clone() as Arc<dyn ObjectStore>), keys: destination_keys.as_ref(), generation, checkpoints: None };
    let source = SalvageSource {
        journal: &journal,
        stream,
        database: DATABASE,
        activation_scope: None,
        kms: source_keys.clone(),
        store: source_store.as_ref(),
    };
    let mut cuts = Vec::new();
    clock.store(20, Ordering::SeqCst);
    commit(
        &mut writer,
        &journal,
        stream,
        20,
        &mut cuts,
        vec![Mutation { key: "outside/x".to_owned(), value: Some(format!("outside-{:016x}", schedule.seed)) }],
    )
    .await;
    let index = writer.fresh_index().await.unwrap();
    assert!(cuts[0].model.pages(cuts[0].receipt.cut, Layout::Reverse)[0].entries.is_empty());
    cuts[0].check(index, Layout::Reverse, "model/a");
    trace.record("empty_historical_page", cuts[0].at(), "reverse");

    clock.store(30, Ordering::SeqCst);
    commit(
        &mut writer,
        &journal,
        stream,
        30,
        &mut cuts,
        vec![
            Mutation { key: "model/a".to_owned(), value: Some(format!("a-{:016x}", schedule.seed)) },
            Mutation { key: "model/b".to_owned(), value: Some(format!("b-{:016x}", !schedule.seed)) },
        ],
    )
    .await;
    let base_head = journal.head(stream).await.unwrap();
    wait_for_core(&journal, stream, base_head, 3).await;
    let prefix = journal.retained_prefix(stream).await.unwrap();
    let portable = writer.portable_backup().await.unwrap().into_bytes();
    let base = PortableBackup::verify_history(&portable, &source).await.unwrap();
    let staging_stream = writer_journal.create(testing::genesis(&keepers, 13)).await.unwrap();
    let staging_clock = clock.clone();
    let mut stager = backup_database(
        backup_options(DESTINATION, staging_stream, 2),
        &writer_journal,
        destination_store.clone(),
        destination_keys.clone(),
        Arc::new(move || Timestamp(staging_clock.load(Ordering::SeqCst))),
    );
    stager.create().await.unwrap();
    assert_eq!(stager.tick(&live(2)).await.unwrap(), Role::Writer(Epoch(1)));
    let staged = stager.prepare_replay_base(&base, &source, BINDING).await.unwrap().unwrap();
    let replacement = if schedule.route.fallback() {
        None
    } else {
        let replacement = stager.prepare_replay_base(&base, &source, BINDING).await.unwrap().unwrap();
        assert_ne!(replacement, staged);
        Some(replacement)
    };
    stager.shutdown_writer().await.unwrap();
    let (bound, prepared_checkpoint, prepared_checkpoint_bytes) =
        prepared.replay_base_details(BINDING, &staged).await.unwrap();
    assert_eq!(bound.through, base_head);
    assert_eq!(bound, signed_cut(base.cut()));
    selected_error(prepared.replay_base_details([42; 32], &staged).await, "rtdb.crypt/invalid-envelope");
    trace.record("prepared_base_chosen", base_head, format!("floor={}", prefix.floor.0));
    trace.record("wrong_recovery_binding_refused", base_head, "rtdb.crypt/invalid-envelope");

    let first_hold = if schedule.route == Route::HoldTail {
        let hold = retain(&mut writer, &cuts[0]).await;
        trace.record("history_hold_admitted", cuts[0].at(), "first");
        Some(hold)
    } else {
        None
    };
    let mut later_hold = None;
    for (number, step) in schedule.steps.iter().enumerate() {
        let time = clock.fetch_add(i64::from(step.delay), Ordering::SeqCst) + i64::from(step.delay);
        if step.delay == 53 {
            assert_eq!(journal.head(stream).await.unwrap(), writer.state().head);
            trace.record("idle_window", writer.state().head, time.to_string());
        }
        commit(&mut writer, &journal, stream, time as u64, &mut cuts, step.mutations.clone()).await;
        let written = cuts.last().unwrap();
        let event = if written.mutations.is_empty() { "receipt_only_chosen" } else { "store_write_chosen" };
        trace.record(event, written.at(), format!("request={}", written.receipt.key));

        if first_hold.is_some() && number == 1 {
            let hold = retain(&mut writer, written).await;
            assert_eq!(
                writer
                    .store_version_hold(READER, StoreVersionHoldRequest::Reopen(first_hold.unwrap().key))
                    .await
                    .unwrap(),
                StoreVersionHoldReply::Held(first_hold.unwrap())
            );
            trace.record("overlapping_history_holds", written.at(), format!("prior={}", cuts[0].at().0));
            later_hold = Some((hold, cuts.len() - 1));
        }
        let read = &cuts[step.read_cut];
        read.check(writer.fresh_index().await.unwrap(), step.layout, &step.point);
        trace.record("independent_read", read.at(), format!("{:?}:{}", step.layout, step.point));

        let retry = &cuts[step.retry_cut];
        let head = journal.head(stream).await.unwrap();
        let response = writer.transact(&transaction(retry.receipt.key, &retry.mutations)).await.unwrap();
        check_receipt(retry.receipt, &response, true);
        assert_eq!(journal.head(stream).await.unwrap(), head);
        trace.record("exact_retry", retry.at(), format!("request={}", retry.receipt.key));
    }

    let conflict = &cuts[schedule.conflict_cut];
    let wrong = Mutation { key: "model/conflicting".to_owned(), value: Some("wrong argument".to_owned()) };
    let before_conflict = journal.head(stream).await.unwrap();
    selected_error(writer.transact(&transaction(conflict.receipt.key, &[wrong])).await, "rtdb/idempotency-key");
    assert_eq!(journal.head(stream).await.unwrap(), before_conflict);
    trace.record("conflicting_retry_refused", conflict.at(), "rtdb/idempotency-key");

    if let Some((later, ordinal)) = later_hold {
        let first = first_hold.unwrap();
        assert_eq!(
            writer.store_version_hold(READER, StoreVersionHoldRequest::Release(first.key)).await.unwrap(),
            StoreVersionHoldReply::Released(first.key)
        );
        assert_eq!(
            writer.store_version_hold(READER, StoreVersionHoldRequest::Reopen(later.key)).await.unwrap(),
            StoreVersionHoldReply::Held(later)
        );
        cuts[ordinal].check(writer.fresh_index().await.unwrap(), Layout::Values, "model/a");
        trace.record("second_hold_survived_first_release", cuts[ordinal].at(), "");
        assert_eq!(
            writer.store_version_hold(READER, StoreVersionHoldRequest::Release(later.key)).await.unwrap(),
            StoreVersionHoldReply::Released(later.key)
        );
    }

    let object_body = format!("retained portable attachment {:016x}", schedule.seed);
    let object = if schedule.route.needs_file() {
        Some(writer.write_file(object_body.as_bytes()).await.unwrap())
    } else {
        None
    };
    let checkpoint = if schedule.route.advances_floor() {
        let at = journal.head(stream).await.unwrap();
        let manifest = writer.checkpoint(object.into_iter().collect()).await.unwrap();
        assert_eq!(journal.retained_prefix(stream).await.unwrap().floor.0, at.0 + 1);
        trace.record("new_retained_checkpoint", at, if object.is_some() { "with_file" } else { "store_only" });
        Some(manifest)
    } else {
        None
    };
    let latest = cuts.last().unwrap();
    for cut in &cuts {
        for layout in [Layout::Values, Layout::Reverse] {
            cut.check(
                writer.fresh_index().await.unwrap(),
                layout,
                KEYS[usize::from(cut.receipt.key) % KEYS.len()],
            );
        }
    }
    trace.record("direct_cut_checked", latest.at(), format!("store_cuts={}", cuts.len()));

    writer.shutdown_writer().await.unwrap();
    if schedule.stopped.is_some() {
        let head = journal.head(stream).await.unwrap();
        assert_eq!(journal.seal(stream, Epoch(2)).await.unwrap(), head);
        let stale = writer_journal
            .append(stream, Epoch(1), Lsn(head.0 + 1), vec![Bytes::from_static(b"stale writer")])
            .await;
        assert_eq!(stale, Err(JournalError::Fenced { current: Epoch(2) }));
        assert_eq!(journal.head(stream).await.unwrap(), head);
        trace.record("stale_writer_epoch_refused", head, "fenced_by_2");
    }
    let sealed = journal.close(stream).await.unwrap();
    sealed.verify(journal.anchor()).unwrap();
    let final_cut = signed_cut(&sealed);
    let end = sealed.end();
    assert!(end > base_head);
    wait_for_core(&journal, stream, end, 3).await;
    let foreign = if schedule.route == Route::ForeignSeal {
        Some(prove_foreign_seal(&journal, &keepers, end).await)
    } else {
        None
    };
    drop(writer);
    source_store.close_and_wait().await;
    let direct = Arc::new(LocalStore::open(&source_path).unwrap());
    let recovered_source = SalvageSource { store: direct.as_ref(), ..source };
    let core = if let Some(slot) = schedule.stopped {
        let outsider = keepers.keepers()[slot];
        keepers.stop(outsider).await.unwrap();
        trace.record("keeper_outside_core_stopped", end, slot.to_string());
        2
    } else {
        3
    };
    let (eligible, keeper_root) = wait_for_core(&journal, stream, end, core).await;
    assert_eq!(keeper_root, final_cut.root);
    let surviving = journal.retained_prefix(stream).await.unwrap();
    assert_eq!(surviving.head, end);
    assert_eq!(surviving.floor != prefix.floor, schedule.route.advances_floor());
    let archive = journal.archive(stream, end).await.unwrap();
    archive.verify(journal.anchor()).unwrap();
    assert!(archive.cut().same_prefix(&sealed));
    for chosen in &cuts {
        let leaf = archive.leaf(chosen.at()).unwrap();
        assert_eq!((leaf.stream, leaf.writer_epoch, leaf.at), (stream, Epoch(1), chosen.at()));
        assert_eq!(leaf.payload_sha256, chosen.payload_sha256);
    }
    source_keys.check_readable(Generation { database: DATABASE, number: 1 }).await.unwrap();
    destination_keys.check_readable(generation).await.unwrap();
    trace.record(
        "journal_core_and_custody_proved",
        end,
        format!("live={core};floor={};source_generation=1;destination_generation=1", surviving.floor.0),
    );

    if let Some(foreign) = foreign {
        selected_error(
            prepared.replay_sealed_tail(BINDING, &staged, &recovered_source, foreign, LINEAGE).await,
            "rtdb/invalid-backup",
        );
        trace.record("foreign_seal_refused", end, "rtdb/invalid-backup");
    } else if schedule.route == Route::ConflictingRoot {
        let mut wrong = final_cut;
        wrong.root[0] ^= 1;
        selected_error(
            prepared.replay_sealed_tail(BINDING, &staged, &recovered_source, wrong, LINEAGE).await,
            "rtdb/recovery-source-conflict",
        );
        trace.record("conflicting_prefix_refused", end, "rtdb/recovery-source-conflict");
    }

    let archive_bytes = {
        let mut bytes = Vec::new();
        archive.write_to(&mut bytes).unwrap();
        bytes
    };
    let mut anchor_bytes = Vec::new();
    journal.anchor().write_to(&mut anchor_bytes).unwrap();
    write_artifact(schedule.seed, "archive", &archive_bytes);
    write_artifact(schedule.seed, "anchor", &anchor_bytes);
    let mut recovery = RecoveryRecord::new(
        schedule.seed,
        final_cut,
        surviving.floor,
        base_head,
        schedule.stopped,
        &archive_bytes,
        &anchor_bytes,
    );
    let evidence = serde_json::json!({
        "stream_id": format!("{:032x}", stream.0),
        "incarnation": DATABASE.simple().to_string(),
        "prepared_through": base_head.0,
        "sealed_through": end.0,
        "floor": surviving.floor.0,
        "eligible_keepers": core,
        "stopped_keeper_slot": schedule.stopped,
        "source_generation": 1,
        "destination_generation": generation.number,
        "archive_sha256": dst_trace::digest(&archive_bytes),
        "anchor_sha256": dst_trace::digest(&anchor_bytes),
        "sealed_root_sha256": dst_trace::hex(&final_cut.root),
        "checkpoint": checkpoint.map(|id| id.to_string()),
        "file": object.map(|id| id.to_string()),
        "certified_store_writes": cuts.iter().map(|cut| serde_json::json!({
            "request": cut.receipt.key,
            "position": cut.at().0,
            "payload_sha256": dst_trace::hex(&cut.payload_sha256),
            "receipt_only": cut.mutations.is_empty(),
        })).collect::<Vec<_>>(),
    });
    write_artifact(schedule.seed, "certified.json", &serde_json::to_vec_pretty(&evidence).unwrap());
    let prepared_key = ObjectKey::new(prepared_checkpoint.to_string()).unwrap();
    let prepared_reads = Arc::new(ObjectReads::new(destination_store.clone(), Some(prepared_key.clone())));
    let replay_files =
        PreparedBackupFiles { store: &(prepared_reads.clone() as Arc<dyn ObjectStore>), keys: destination_keys.as_ref(), generation, checkpoints: None };
    let prepared_result =
        replay_files.replay_sealed_tail(BINDING, &staged, &recovered_source, final_cut, LINEAGE).await.unwrap();
    assert_eq!(prepared_result.is_none(), schedule.route.fallback());
    let prepared_base_key = ObjectKey::new("prepared-fixture/base").unwrap();
    let prepared_tail_key = ObjectKey::new("prepared-fixture/sealed-tail").unwrap();
    let persisted = if let Some((package, prepared_result)) = prepared_result {
        assert!(prepared_result.cut().same_prefix(&sealed));
        assert_eq!(prepared_result.prefix_cut().unwrap(), bound);
        let verified = prepared_result.into_backup();
        check_archive(&verified, &cuts, end).await;
        assert_eq!(verified.signed_source_cut(), final_cut);
        let package = Bytes::from(package.into_bytes());
        destination_store.put(&prepared_base_key, staged.clone()).await.unwrap();
        destination_store.put(&prepared_tail_key, package.clone()).await.unwrap();
        write_artifact(schedule.seed, "prepared-base", &staged);
        let checkpoint = destination_store
            .get_fresh(&ObjectKey::new(prepared_checkpoint.to_string()).unwrap())
            .await
            .unwrap();
        write_artifact(schedule.seed, "prepared-checkpoint", &checkpoint);
        write_artifact(schedule.seed, "prepared-tail", &package);
        trace.record("prepared_package_verified", end, "all_exact_cuts_and_receipts");
        let mut work = prepared_reads.work();
        assert_eq!(work["checkpoint_fetches"], 1);
        assert_eq!(prepared_reads.observed_bytes(), prepared_checkpoint_bytes as u64);
        work.insert("certified_tail_records", end.0 - bound.through.0);
        trace.record("prepared_checkpoint_fetch_count", end, work["checkpoint_fetches"].to_string());
        if core == 2 {
            let mut required = recovery.journal_requirements();
            required.extend([
                format!("prepared-base:{}", dst_trace::digest(&staged)),
                format!("checkpoint:{prepared_checkpoint}"),
                format!("destination-generation:{}:{}", DESTINATION.simple(), generation.number),
            ]);
            recovery.observations.push(RecoveryObservation {
                mode: Mode::ReducedCore,
                verdict: "recovered",
                eligible_keepers: eligible.clone(),
                required,
                missing: vec![],
                work,
                observed_object_bytes: prepared_reads.observed_bytes(),
                milestones: vec!["stale_writer_epoch_refused", "exact_tail_verified", "receipt_verified"],
                refusal_code: None,
            });
            trace.record("reduced_core_prepared_recovered", end, "exact_tail_and_receipts");
        }
        Some((Sha256::digest(&staged), Sha256::digest(&package)))
    } else {
        trace.record(
            "prepared_route_bypassed",
            end,
            if surviving.floor == prefix.floor {
                "unsupported_store_hold_records"
            } else {
                "retained_floor_moved"
            },
        );
        None
    };

    if let Some(file) = object {
        let checkpoint_id = checkpoint.unwrap();
        let manifest = read_fresh_manifest(direct.as_ref(), source_keys.as_ref(), checkpoint_id).await.unwrap();
        assert_eq!(manifest.contents().files, vec![file]);
        assert_eq!(
            read_file(direct.as_ref(), source_keys.as_ref(), file).await.unwrap().bytes.as_slice(),
            object_body.as_bytes()
        );
        trace.record("physical_file_reachable", end, "manifest_and_ciphertext_verified");
        for (name, id) in [("source-checkpoint", checkpoint_id), ("required-source-file", file)] {
            let ciphertext = direct.get_fresh(&ObjectKey::new(id.to_string()).unwrap()).await.unwrap();
            assert_eq!(<[u8; 32]>::from(Sha256::digest(&ciphertext)), id.digest);
            write_artifact(schedule.seed, name, &ciphertext);
        }
        if let Some(error) = schedule.route.file_error() {
            let key = ObjectKey::new(file.to_string()).unwrap();
            direct.delete(&key).await.unwrap();
            if schedule.route == Route::ChangedFile {
                direct
                    .put(&key, Bytes::from_static(b"different object at the same provider key"))
                    .await
                    .unwrap();
            }
            selected_error(read_file(direct.as_ref(), source_keys.as_ref(), file).await, error);
            trace.record("required_object_disqualified", end, error);
            selected_error(RecoveryBackup::select(&recovered_source, end, vec![]).await, error);
            assert_eq!(journal.retained_prefix(stream).await.unwrap(), surviving);
            trace.record("unrecoverable_file_refused", end, error);
        }
    }

    if schedule.route.file_error().is_none() {
        let checkpoint_key = checkpoint.map(|id| ObjectKey::new(id.to_string()).unwrap());
        let core_reads = ObjectReads::new(direct.clone(), checkpoint_key.clone());
        let measured =
            SalvageSource { store: &core_reads, kms: recovered_source.kms.clone(), ..recovered_source };
        let (full, keeper) = RecoveryBackup::select_with_prepared_files(
            &measured,
            end,
            vec![],
            &mut SalvageEvidence::default(),
            Some(&prepared),
        )
        .await
        .unwrap();
        assert!(keeper.is_some());
        assert!(full.cut().same_prefix(&sealed));
        let package = full.portable_package().await.unwrap().into_bytes();
        let verified = PortableBackup::verify_history(&package, &recovered_source).await.unwrap().into_backup();
        assert_eq!(verified.signed_source_cut(), final_cut);
        check_archive(&verified, &cuts, end).await;
        trace.record("full_replay_package_verified", end, "all_exact_cuts_and_receipts");
        if let Some(file) = object {
            let key = ObjectKey::new(file.to_string()).unwrap();
            let required_file = format!("source-file:{file}");
            let mut required = recovery.journal_requirements();
            required.extend([format!("checkpoint:{}", checkpoint.unwrap()), required_file.clone()]);
            if core == 2 {
                let mut work = core_reads.work();
                assert!(work["checkpoint_fetches"] >= 1);
                assert!(core_reads.observed_bytes() > 0);
                work.insert("certified_retained_records", end.0 - surviving.floor.0 + 1);
                recovery.observations.push(RecoveryObservation {
                    mode: Mode::ReducedCore,
                    verdict: "recovered",
                    eligible_keepers: eligible.clone(),
                    required: required.clone(),
                    missing: vec![],
                    work,
                    observed_object_bytes: core_reads.observed_bytes(),
                    milestones: vec![
                        "stale_writer_epoch_refused",
                        "exact_cut_verified",
                        "required_object_verified",
                        "receipt_verified",
                    ],
                    refusal_code: None,
                });
                trace.record("reduced_core_file_recovered", end, "exact_cut_object_and_receipts");
            }
            direct.delete(&key).await.unwrap();
            if core == 2 {
                const MISSING: &str = "rtdb.storage/missing-object";
                selected_error(read_file(direct.as_ref(), source_keys.as_ref(), file).await, MISSING);
                let missing_reads = ObjectReads::new(direct.clone(), checkpoint_key);
                let unavailable = SalvageSource {
                    store: &missing_reads,
                    kms: recovered_source.kms.clone(),
                    ..recovered_source
                };
                selected_error(RecoveryBackup::select(&unavailable, end, vec![]).await, MISSING);
                assert_eq!(wait_for_core(&journal, stream, end, core).await, (eligible.clone(), keeper_root));
                assert_eq!(journal.retained_prefix(stream).await.unwrap(), surviving);
                recovery.observations.push(RecoveryObservation {
                    mode: Mode::MissingPrerequisite,
                    verdict: "refused",
                    eligible_keepers: eligible.clone(),
                    required,
                    missing: vec![required_file],
                    work: missing_reads.work(),
                    observed_object_bytes: missing_reads.observed_bytes(),
                    milestones: vec!["same_core_retained", "exact_cut_unchanged", "required_object_absent"],
                    refusal_code: Some(MISSING),
                });
                trace.record("same_core_missing_required_file_refused", end, MISSING);
            }
            let destination_file = install_file(
                &keepers,
                &journal,
                destination_store.clone(),
                destination_keys.clone(),
                clock,
                verified,
                file,
                object_body.as_bytes(),
                latest,
            )
            .await;
            let relocation = serde_json::json!({
                "source_file": file.to_string(),
                "destination_file": destination_file.to_string(),
                "plaintext_sha256": dst_trace::digest(object_body.as_bytes()),
                "source_removed_before_install": true,
                "destination_reopened_after_writer_shutdown": true,
            });
            write_artifact(
                schedule.seed,
                "file-relocation.json",
                &serde_json::to_vec_pretty(&relocation).unwrap(),
            );
            trace.record("destination_file_reopened_without_source", end, "exact_relocations");
        }
        write_artifact(schedule.seed, "full-backup", &package);
    }
    direct.close_and_wait().await;
    destination_store.close_and_wait().await;
    keepers.shutdown().await.unwrap();
    if let Some((base_digest, tail_digest)) = persisted {
        trace.record("source_keepers_offline", end, "zero_reachable");
        let reopened = Arc::new(LocalStore::open(&destination_path).unwrap());
        let local_reads = Arc::new(ObjectReads::new(reopened.clone(), Some(prepared_key)));
        let image = local_reads.get_fresh(&prepared_base_key).await.unwrap();
        let tail = local_reads.get_fresh(&prepared_tail_key).await.unwrap();
        assert_eq!(Sha256::digest(&image), base_digest);
        assert_eq!(Sha256::digest(&tail), tail_digest);
        let prepared = PreparedBackupFiles { store: &(reopened.clone() as Arc<dyn ObjectStore>), keys: destination_keys.as_ref(), generation, checkpoints: None };
        let credentials = || PreparedReplaySource {
            database: DATABASE,
            application: ApplicationStream { stream, anchor: journal.anchor() },
            scope: None,
            keys: source_keys.clone(),
        };
        selected_error(
            prepared
                .open_sealed_tail(BINDING, &image, credentials(), &tail, b"wrong immutable source prefix")
                .await,
            "rtdb/invalid-backup",
        );
        selected_error(
            prepared.open_sealed_tail(BINDING, &replacement.unwrap(), credentials(), &tail, LINEAGE).await,
            "rtdb/invalid-backup",
        );
        let mut corrupt = tail.to_vec();
        *corrupt.last_mut().unwrap() ^= 1;
        selected_error(
            prepared.open_sealed_tail(BINDING, &image, credentials(), &corrupt, LINEAGE).await,
            "rtdb.crypt/invalid-envelope",
        );
        trace.record("offline_artifact_substitutions_refused", end, "lineage,base,tail");
        let local_prepared =
            PreparedBackupFiles { store: &(local_reads.clone() as Arc<dyn ObjectStore>), keys: destination_keys.as_ref(), generation, checkpoints: None };
        let exact = local_prepared
            .open_sealed_tail(BINDING, &image, credentials(), &tail, LINEAGE)
            .await
            .unwrap()
            .into_backup();
        assert_eq!(exact.signed_source_cut(), final_cut);
        check_archive(&exact, &cuts, end).await;
        trace.record("prepared_package_offline_verified", end, "all_exact_cuts_and_receipts");
        let mut work = local_reads.work();
        assert_eq!(work["checkpoint_fetches"], 1);
        assert_eq!(work["object_read_calls"], 3);
        assert_eq!(local_reads.observed_bytes(), (image.len() + tail.len() + prepared_checkpoint_bytes) as u64);
        work.insert("certified_tail_records", end.0 - bound.through.0);
        work.insert("peer_requests", 0);
        let mut required = recovery.journal_requirements();
        required.extend([
            format!("prepared-base:{}", dst_trace::digest(&image)),
            format!("checkpoint:{prepared_checkpoint}"),
            format!("sealed-tail:{}", dst_trace::digest(&tail)),
            format!("destination-generation:{}:{}", DESTINATION.simple(), generation.number),
        ]);
        recovery.observations.push(RecoveryObservation {
            mode: Mode::LocalPrepared,
            verdict: "recovered",
            eligible_keepers: vec![],
            required,
            missing: vec![],
            work,
            observed_object_bytes: local_reads.observed_bytes(),
            milestones: vec![
                "source_keepers_offline",
                "checkpoint_fetched_once",
                "exact_tail_verified",
                "receipt_verified",
            ],
            refusal_code: None,
        });
        trace.record(
            "local_prepared_work_verified",
            end,
            "3_local_reads_1_checkpoint_fetch_0_source_coordination",
        );
        reopened.close_and_wait().await;
    }
    recovery.write();
    trace.record("case_complete", end, format!("{:?}", schedule.route));
    !recovery.observations.is_empty()
}

#[test]
fn seeded_prepared_history() {
    let worker = std::thread::Builder::new()
        .stack_size(16 << 20)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(run_schedules())
        })
        .unwrap();
    if let Err(failure) = worker.join() {
        std::panic::resume_unwind(failure);
    }
}

async fn run_schedules() {
    let explicit = env::var_os("RTDB_DST_SCHEDULE");
    let first = env_integer("RTDB_DST_SEED");
    let count = env_integer("RTDB_DST_SEEDS");
    let default = explicit.is_none() && first.is_none() && count.is_none();
    let schedules = if let Some(path) = explicit {
        vec![serde_json::from_slice::<Schedule>(&fs::read(path).unwrap()).unwrap()]
    } else {
        let count = count.unwrap_or(if first.is_some() { 1 } else { SEEDS });
        let start = first.unwrap_or(0);
        assert!((1..=4_096).contains(&count));
        (start..start.checked_add(count).unwrap()).map(Schedule::from_seed).collect()
    };
    let expected = env::var_os("RTDB_DST_EXPECT_TRACE").map(|path| fs::read_to_string(path).unwrap());
    assert!(expected.is_none() || schedules.len() == 1);
    let mut reached = BTreeSet::new();
    let mut observed_reads = BTreeSet::new();
    let mut observed_milestones = BTreeSet::new();
    let mut recovery_evidence_cases = 0;
    for schedule in &schedules {
        assert_eq!(schedule.schema_version, 1);
        assert!((6..=10).contains(&schedule.steps.len()));
        assert!(schedule.steps.iter().any(|step| step.mutations.is_empty()));
        assert!(schedule.stopped.is_none_or(|slot| slot < 3));
        assert!(schedule.conflict_cut < 2);
        for (number, step) in schedule.steps.iter().enumerate() {
            assert!(step.read_cut < number + 3 && step.retry_cut < number + 3);
            assert!((2..=53).contains(&step.delay));
        }
        let mut trace = Trace { schedule, events: Vec::new() };
        let recorded = tokio::time::timeout(Duration::from_secs(30), Box::pin(run(&mut trace)))
            .await
            .expect("prepared recovery timed out");
        recovery_evidence_cases += usize::from(recorded);
        assert_eq!(trace.events.last().unwrap().0, "case_complete");
        observed_reads.extend(trace.events.iter().filter_map(|(event, _, detail)| {
            (*event == "independent_read").then(|| detail.split_once(':').unwrap().0.to_owned())
        }));
        observed_milestones.extend(trace.events.iter().map(|(event, _, _)| *event));
        reached.insert((schedule.route, schedule.stopped.is_some()));
        trace.write("run").unwrap();
        if let Some(expected) = &expected {
            check_replay(schedule.seed, expected, &trace.contents());
        }
    }
    if default {
        let required = Route::ALL.into_iter().flat_map(|route| [(route, false), (route, true)]).collect();
        assert_eq!(reached, required);
        assert_eq!(recovery_evidence_cases, 7);
        assert_eq!(
            observed_reads,
            BTreeSet::from(["KeysOnly", "Reverse", "Slices", "Values"].map(str::to_owned))
        );
        for event in [
            "empty_historical_page",
            "receipt_only_chosen",
            "idle_window",
            "overlapping_history_holds",
            "second_hold_survived_first_release",
            "conflicting_retry_refused",
            "prepared_package_verified",
            "prepared_package_offline_verified",
            "offline_artifact_substitutions_refused",
            "stale_writer_epoch_refused",
            "reduced_core_prepared_recovered",
            "reduced_core_file_recovered",
            "same_core_missing_required_file_refused",
            "local_prepared_work_verified",
            "full_replay_package_verified",
            "destination_file_reopened_without_source",
            "required_object_disqualified",
        ] {
            assert!(observed_milestones.contains(event), "the default corpus never reached {event}");
        }
    }
    println!(
        "DST_RESULT {}",
        serde_json::json!({
            "schema_version": 1, "suite": "rtdb-prepared-history", "status": "passed",
            "seed_first": schedules[0].seed, "seed_count": schedules.len(),
            "covered_dispositions": reached.len(),
            "covered_read_layouts": observed_reads.len(),
        "recovery_evidence_cases": recovery_evidence_cases,
            "execution_scope": "certified_prepared_and_full_portable_replay_native_wal",
        })
    );
}
