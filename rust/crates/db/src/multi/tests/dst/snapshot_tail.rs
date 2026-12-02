use std::{collections::BTreeSet, env, fs, path::PathBuf, sync::Arc, time::Duration};

use bytes::Bytes;
use rtdb_index::branches::BranchIndex;
use rtdb_stream_journal::{
    Epoch, HistoryArchive, Journal, Lsn, Page, StreamId, StreamJournal, testing,
};
use rtdb_types::{
    MemoryBudget, Timestamp, dst_trace,
    rtdb_v1::{At, Layer, MAIN_BRANCH},
};
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;

use super::{
    Cluster, DATABASE, ExpectedReceipt, HOLD, Layout, Model, Mutation, READER, SIGNED_PRINCIPALS,
    check_receipt, check_replay, env_integer, expected_receipt, index_pages, isolate, live, mix,
    oracle, transaction, watch_receiver,
};
use crate::multi::{
    Role, SalvageSource, StoreVersionHoldKey, StoreVersionHoldReply, StoreVersionHoldRequest,
    WritePipeline, backup::replay_test_retained, deferred::Announcement,
    store_hold::StoreReadPoint,
};

const DEFAULT_SEEDS: u64 = 16;
const MAX_SEEDS: u64 = 4_096;
const TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
enum TailFault {
    None,
    Missing,
    Duplicate,
    Reordered,
    ForeignStream,
    Truncated,
    OmittedReceipt,
    AlteredCheckpoint,
}

impl TailFault {
    const ALL: [Self; 8] = [
        Self::None,
        Self::Missing,
        Self::Duplicate,
        Self::Reordered,
        Self::ForeignStream,
        Self::Truncated,
        Self::OmittedReceipt,
        Self::AlteredCheckpoint,
    ];

    fn error(self) -> &'static str {
        match self {
            Self::None => "",
            Self::ForeignStream => "rtdb/salvage-cut",
            _ => "rtdb/salvage-records",
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Schedule {
    schema_version: u8,
    seed: u64,
    fault: TailFault,
    keep_one_stopped: bool,
    takeover_tick: i64,
    base: Vec<Mutation>,
    held: Vec<Mutation>,
    latest: Vec<Mutation>,
    probe: Vec<Mutation>,
}

impl Schedule {
    fn from_seed(seed: u64) -> Self {
        let value = mix(seed ^ 0x726f_7773_0000_1001);
        let put = |key: &str, rotation| Mutation {
            key: key.to_owned(),
            value: Some(format!("{:016x}", value.rotate_left(rotation))),
        };
        Self {
            schema_version: 1,
            seed,
            fault: TailFault::ALL[(seed % TailFault::ALL.len() as u64) as usize],
            keep_one_stopped: (seed / TailFault::ALL.len() as u64) % 2 == 1,
            takeover_tick: 300 + (mix(seed ^ 0x636c_6f63_6b00_1002) % 64) as i64,
            base: vec![put("model/a", 0), put("model/m", 11), put("outside", 17)],
            held: vec![put("model/b", 23)],
            latest: vec![
                Mutation {
                    key: "model/a".to_owned(),
                    value: None,
                },
                put("model/b", 37),
                put("model/z", 41),
            ],
            probe: vec![put("model/p", 53)],
        }
    }
}

#[derive(Serialize)]
struct Mark {
    seq: usize,
    event: &'static str,
    position: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    fault: Option<TailFault>,
    #[serde(skip_serializing_if = "Option::is_none")]
    refusal: Option<&'static str>,
}

struct Trace {
    schedule: Schedule,
    marks: Vec<Mark>,
}

impl Trace {
    fn mark(&mut self, event: &'static str, at: Lsn) {
        self.marks.push(Mark {
            seq: self.marks.len() + 1,
            event,
            position: at.0,
            fault: None,
            refusal: None,
        });
    }

    fn refused(&mut self, at: Lsn, fault: TailFault) {
        self.mark("tail_refused", at);
        let mark = self.marks.last_mut().unwrap();
        mark.fault = Some(fault);
        mark.refusal = Some(fault.error());
    }

    fn contents(&self) -> String {
        let mut contents = String::new();
        for mark in &self.marks {
            contents.push_str(&serde_json::to_string(mark).unwrap());
            contents.push('\n');
        }
        contents
    }

    fn report(&self, name: &str) -> std::io::Result<()> {
        if let Some(dir) = artifact_dir() {
            fs::create_dir_all(&dir)?;
            let prefix = format!("rtdb-snapshot-tail-{}-{name}", self.schedule.seed);
            fs::write(
                dir.join(format!("{prefix}.schedule.json")),
                serde_json::to_vec_pretty(&self.schedule)?,
            )?;
            fs::write(dir.join(format!("{prefix}.jsonl")), self.contents())?;
        }
        Ok(())
    }
}

impl Drop for Trace {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!(
                "RTDB snapshot-tail seed {} reached these decisions:\n{}",
                self.schedule.seed,
                self.contents()
            );
            if let Err(error) = self.report("failure") {
                eprintln!("Could not save snapshot-tail failure: {error}");
            }
        }
    }
}

fn artifact_dir() -> Option<PathBuf> {
    env::var_os("RTDB_DST_ARTIFACTS").map(PathBuf::from)
}

fn check_reads(index: &BranchIndex, at: At, expected: ExpectedReceipt, model: &Model) {
    let view = index
        .view(MAIN_BRANCH, at, Layer::Merged, index.head().system_time)
        .unwrap();
    assert_eq!(view.cut(), expected.cut);
    for key in [
        b"model/a".as_slice(),
        b"model/b",
        b"model/p",
        b"model/z",
        b"outside",
        b"missing",
    ] {
        assert_eq!(
            view.store_value(key).unwrap(),
            model.value(key),
            "point {:?}",
            String::from_utf8_lossy(key)
        );
    }
    for layout in [Layout::Values, Layout::Reverse] {
        let expected = model.pages(expected.cut, layout);
        let actual = index_pages(index, at, layout);
        assert_eq!(
            oracle::check_pages(&actual, &expected),
            Ok(()),
            "expected {expected:?}, observed {actual:?}"
        );
    }
}

#[derive(Debug, Eq, PartialEq)]
enum TailViolation {
    SourceIdentity,
    Position,
    Payload,
}

fn audit_tail(
    page: &Page,
    archive: &HistoryArchive,
    stream: StreamId,
    floor: Lsn,
    end: Lsn,
) -> Result<(), TailViolation> {
    if archive.cut().stream() != stream || archive.end() != end {
        return Err(TailViolation::SourceIdentity);
    }
    if page.floor != floor
        || page.head != end
        || !page
            .records
            .iter()
            .map(|(position, _)| position.0)
            .eq(floor.0..=end.0)
    {
        return Err(TailViolation::Position);
    }
    for (position, bytes) in &page.records {
        let leaf = archive
            .leaf(*position)
            .map_err(|_| TailViolation::Payload)?;
        if leaf.stream != stream
            || leaf.at != *position
            || dst_trace::hex(&leaf.payload_sha256) != dst_trace::digest(bytes)
        {
            return Err(TailViolation::Payload);
        }
    }
    Ok(())
}

fn write_certified_evidence(
    seed: u64,
    observer: &StreamJournal,
    archive: &HistoryArchive,
    page: &Page,
    covered: Lsn,
    announced: Lsn,
    receipt: Lsn,
) {
    if seed != 0 {
        return;
    }
    let Some(directory) = artifact_dir() else {
        return;
    };
    fs::create_dir_all(&directory).unwrap();
    let mut raw = Vec::new();
    archive.write_to(&mut raw).unwrap();
    fs::write(directory.join("rtdb-snapshot-tail-0.archive"), raw).unwrap();
    let mut anchor = Vec::new();
    observer.anchor().write_to(&mut anchor).unwrap();
    fs::write(directory.join("rtdb-snapshot-tail-0.anchor"), anchor).unwrap();
    let cut = archive.cut();
    let manifest = serde_json::json!({
        "stream_id": format!("{:032x}", cut.stream().0), "incarnation": DATABASE.simple().to_string(),
        "covered_position": covered.0, "checkpoint_position": announced.0, "receipt_only_position": receipt.0,
        "tail_first": page.floor.0, "tail_through": page.head.0, "root_sha256": dst_trace::hex(&cut.root()),
        "tail": page.records.iter().map(|(position, bytes)| serde_json::json!({
            "position": position.0, "payload_sha256": dst_trace::digest(bytes),
        })).collect::<Vec<_>>(),
    });
    fs::write(
        directory.join("rtdb-snapshot-tail-0.certified.json"),
        serde_json::to_vec_pretty(&manifest).unwrap(),
    )
    .unwrap();
}

async fn run(trace: &mut Trace) -> TailFault {
    let schedule = trace.schedule.clone();
    let options = testing::Options::new(SIGNED_PRINCIPALS).seed(schedule.seed);
    let mut keepers = testing::Cluster::in_memory(options).await.unwrap();
    let observer = StreamJournal::for_cluster(&keepers, SIGNED_PRINCIPALS[2]).unwrap();
    let journal = StreamJournal::for_cluster(&keepers, SIGNED_PRINCIPALS[0]).unwrap();
    let stream = journal.create(testing::genesis(&keepers, 1)).await.unwrap();
    let cluster = Cluster::new();
    let memory = MemoryBudget::new(64 << 20);
    let mut holder = cluster
        .signed_node(&keepers, stream, 1)
        .with_sql_checkpoints(Arc::clone(&memory));
    holder.create().await.unwrap();
    assert_eq!(holder.tick(&live(1)).await.unwrap(), Role::Writer(Epoch(1)));

    let mut model = Model::default();
    cluster.at(20);
    let base = expected_receipt(&observer, stream, 1, 20).await;
    check_receipt(
        base,
        &holder
            .transact(&transaction(1, &schedule.base))
            .await
            .unwrap(),
        false,
    );
    model.commit(base, &schedule.base);
    let base_model = model.clone();
    let covered = observer.head(stream).await.unwrap();
    let capture = holder.capture_checkpoint(1).await.unwrap().unwrap();
    assert_eq!(capture.through(), covered);
    trace.mark("checkpoint_captured", covered);

    cluster.at(30);
    let held = expected_receipt(&observer, stream, 2, 30).await;
    check_receipt(
        held,
        &holder
            .transact(&transaction(2, &schedule.held))
            .await
            .unwrap(),
        false,
    );
    model.commit(held, &schedule.held);
    let held_model = model.clone();
    trace.mark(
        "append_between_capture_and_announcement",
        Lsn(held.cut.basis.position()),
    );

    let prepared = holder.checkpoint_builder().build(capture).await.unwrap();
    assert!(matches!(
        holder.announce_checkpoint(prepared).await.unwrap(),
        Announcement::Announced(_)
    ));
    let initial = observer.retained_prefix(stream).await.unwrap();
    let announced = initial.checkpoint.unwrap();
    assert_eq!(initial.floor.0, covered.0 + 1);
    assert!(announced.0 > initial.floor.0);
    trace.mark("checkpoint_installed", announced);

    let held_basis = held.cut.basis;
    holder
        .hold_journal(HOLD, initial.floor, None)
        .await
        .unwrap();
    let retain = StoreVersionHoldRequest::Retain {
        basis: held_basis,
        expires_at: Timestamp(10_000),
        change_history: true,
    };
    let StoreVersionHoldReply::Held(hold) =
        holder.store_version_hold(READER, retain).await.unwrap()
    else {
        panic!("Store historical hold")
    };
    trace.mark("historical_hold_admitted", Lsn(held_basis.position()));

    cluster.at(50);
    let receipt_only = expected_receipt(&observer, stream, 3, 50).await;
    check_receipt(
        receipt_only,
        &holder.transact(&transaction(3, &[])).await.unwrap(),
        false,
    );
    let receipt_at = Lsn(receipt_only.cut.basis.position());
    trace.mark("receipt_only_chosen", receipt_at);

    cluster.at(60);
    let latest = expected_receipt(&observer, stream, 4, 60).await;
    check_receipt(
        latest,
        &holder
            .transact(&transaction(4, &schedule.latest))
            .await
            .unwrap(),
        false,
    );
    model.commit(latest, &schedule.latest);
    let end = observer.head(stream).await.unwrap();
    assert_eq!(Lsn(latest.cut.basis.position()), end);
    check_reads(
        holder.fresh_index().await.unwrap(),
        At::Exactly(latest.cut.basis),
        latest,
        &model,
    );
    check_receipt(base, &holder.tx_status(&[1; 16]).await.unwrap(), true);
    check_receipt(
        receipt_only,
        &holder.tx_status(&[3; 16]).await.unwrap(),
        true,
    );
    trace.mark("uninterrupted_cut_checked", end);
    let foreign = if schedule.fault == TailFault::ForeignStream {
        Some(foreign_archive(&observer, &keepers, end).await)
    } else {
        None
    };

    let stopping = schedule.keep_one_stopped.then(|| keepers.keepers()[0]);
    let survivor = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let survivors = observer.survivors(stream).await.unwrap();
            if let Some(survivor) = survivors.into_iter().find(|survivor| {
                survivor.end() == end && stopping != Some(survivor.keeper().keeper())
            }) {
                break survivor;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }).await.expect("No keeper in the surviving core stored the certified predecessor cut");
    trace.mark("certified_predecessor_cut_persisted", end);

    isolate(&keepers, SIGNED_PRINCIPALS[0]);
    drop(holder);
    trace.mark("holder_crashed", end);
    if let Some(voter) = stopping {
        keepers.stop(voter).await.unwrap();
        trace.mark("keeper_still_stopped", end);
    }
    let archive = observer.salvage_archive(&survivor).await.unwrap();
    archive.verify(observer.anchor()).unwrap();
    let page = observer
        .salvage_read(&survivor, initial.floor, 64)
        .await
        .unwrap();
    assert_eq!(
        audit_tail(&page, &archive, stream, initial.floor, end),
        Ok(())
    );
    write_certified_evidence(
        schedule.seed,
        &observer,
        &archive,
        &page,
        covered,
        announced,
        receipt_at,
    );
    trace.mark("retained_tail_authenticated", end);

    let source = SalvageSource {
        journal: &observer,
        stream,
        database: DATABASE,
        activation_scope: None,
        kms: cluster.kms.clone(),
        store: cluster.store.as_ref(),
    };
    let reconstructed = replay_test_retained(&source, &archive, page.clone(), end)
        .await
        .unwrap();
    check_reads(
        reconstructed.transactions.index(),
        At::Exactly(base.cut.basis),
        base,
        &base_model,
    );
    check_reads(
        reconstructed.transactions.index(),
        At::Exactly(latest.cut.basis),
        latest,
        &model,
    );
    check_reads(
        reconstructed.transactions.index(),
        At::Exactly(held_basis),
        held,
        &held_model,
    );
    check_receipt(
        base,
        &reconstructed.transactions.tx_status(&[1; 16]).unwrap(),
        true,
    );
    check_receipt(
        receipt_only,
        &reconstructed.transactions.tx_status(&[3; 16]).unwrap(),
        true,
    );
    trace.mark("certified_cut_reconstructed", end);

    if schedule.fault != TailFault::None {
        let (mutated_page, mutated_archive, violation) =
            mutate(schedule.fault, page, archive, announced, receipt_at, foreign);
        assert_eq!(
            audit_tail(&mutated_page, &mutated_archive, stream, initial.floor, end),
            Err(violation)
        );
        let error = match replay_test_retained(&source, &mutated_archive, mutated_page, end).await {
            Err(error) => error,
            Ok(_) => panic!(
                "A malformed certified tail reconstructed successfully: {:?}",
                schedule.fault
            ),
        };
        assert_eq!(error.code, schedule.fault.error(), "{error}");
        let retained = observer.retained_prefix(stream).await.unwrap();
        assert_eq!(retained.head, end);
        assert_eq!(retained.floor, initial.floor);
        assert_eq!(retained.checkpoint, Some(announced));
        trace.refused(end, schedule.fault);
    }

    cluster.at(schedule.takeover_tick);
    let mut successor = cluster
        .signed_node(&keepers, stream, 2)
        .with_sql_checkpoints(memory);
    let Role::Writer(epoch) = successor.tick(&live(2)).await.unwrap() else {
        panic!("No successor after the holder lease expired")
    };
    assert!(epoch.0 > 1);
    trace.mark("successor_activated", end);
    check_reads(
        successor.fresh_index().await.unwrap(),
        At::Latest,
        latest,
        &model,
    );
    check_receipt(base, &successor.tx_status(&[1; 16]).await.unwrap(), true);
    check_receipt(
        receipt_only,
        &successor.tx_status(&[3; 16]).await.unwrap(),
        true,
    );
    trace.mark("receipt_lookup_recovered", receipt_at);

    assert_eq!(
        successor
            .store_version_hold(READER, StoreVersionHoldRequest::Reopen(hold.key))
            .await
            .unwrap(),
        StoreVersionHoldReply::Held(hold)
    );
    let id = [10; 16];
    let receiver = watch_receiver(11);
    let turn = successor
        .enter_held_store_turn(
            StoreReadPoint::Read(At::Exactly(held_basis)),
            READER,
            hold.key,
            id,
            receiver,
        )
        .await
        .unwrap();
    assert_eq!(turn.basis(), held_basis);
    check_reads(
        successor.fresh_index().await.unwrap(),
        At::Exactly(held_basis),
        held,
        &held_model,
    );
    successor
        .check_local_store_basis(held_basis, &[], Some(&turn))
        .await
        .unwrap();
    drop(turn);
    successor
        .finish_held_store_watch(
            StoreVersionHoldKey {
                basis: held_basis,
                id,
            },
            READER,
            receiver,
        )
        .await
        .unwrap();
    trace.mark("historical_read_recovered", Lsn(held_basis.position()));

    cluster.at(schedule.takeover_tick + 10);
    let probe = expected_receipt(&observer, stream, 5, (schedule.takeover_tick + 10) as u64).await;
    let successor = Arc::new(Mutex::new(successor));
    let driver = WritePipeline::start(Arc::clone(&successor));
    check_receipt(
        probe,
        &driver
            .transact(transaction(5, &schedule.probe))
            .await
            .unwrap(),
        false,
    );
    model.commit(probe, &schedule.probe);
    let probe_at = Lsn(probe.cut.basis.position());
    assert_eq!(observer.head(stream).await.unwrap(), probe_at);
    trace.mark("first_successor_append", probe_at);

    let mut reread = cluster.signed_node(&keepers, stream, 3);
    check_reads(
        reread.fresh_index().await.unwrap(),
        At::Latest,
        probe,
        &model,
    );
    let mut local = successor.lock().await;
    let through = observer.head(stream).await.unwrap();
    let capture = local.capture_checkpoint(1).await.unwrap().unwrap();
    assert_eq!(capture.through(), through);
    let prepared = local.checkpoint_builder().build(capture).await.unwrap();
    assert!(matches!(
        local.announce_checkpoint(prepared).await.unwrap(),
        Announcement::Retained(_)
    ));
    let before_release = observer.retained_prefix(stream).await.unwrap();
    assert_eq!(oracle::check_hold(&before_release, initial.floor), Ok(()));
    trace.mark("held_floor_preserved", initial.floor);
    assert_eq!(
        local
            .store_version_hold(READER, StoreVersionHoldRequest::Release(hold.key))
            .await
            .unwrap(),
        StoreVersionHoldReply::Released(hold.key)
    );
    local.unhold_journal(HOLD).await.unwrap();
    local.checkpoint_retained_suffix(1).await.unwrap().unwrap();
    let trimmed = observer.retained_prefix(stream).await.unwrap();
    let retained = observer
        .read(stream, trimmed.floor, 64, Duration::ZERO)
        .await
        .unwrap();
    assert_eq!(
        oracle::check_reclaim(
            &trimmed,
            through,
            local.state().retained_bytes(),
            &retained.records
        ),
        Ok(())
    );
    trace.mark("trim_floor_checked", trimmed.floor);
    drop(local);
    driver.shutdown().await.unwrap();
    keepers.shutdown().await.unwrap();
    schedule.fault
}

async fn foreign_archive(observer: &StreamJournal, keepers: &testing::Cluster, end: Lsn) -> HistoryArchive {
    let other = observer.create(testing::genesis(keepers, 2)).await.unwrap();
    observer.seal(other, Epoch(1)).await.unwrap();
    let records = vec![Bytes::from_static(b"authentic but unrelated"); end.0 as usize];
    observer.append(other, Epoch(1), Lsn(1), records).await.unwrap();
    let archive = observer.archive(other, end).await.unwrap();
    archive.verify(observer.anchor()).unwrap();
    archive
}

fn mutate(
    fault: TailFault,
    mut page: Page,
    mut archive: HistoryArchive,
    announced: Lsn,
    receipt: Lsn,
    foreign: Option<HistoryArchive>,
) -> (Page, HistoryArchive, TailViolation) {
    let violation = match fault {
        TailFault::None => unreachable!(),
        TailFault::Missing => {
            page.records.remove(0);
            TailViolation::Position
        }
        TailFault::Duplicate => {
            page.records.insert(0, page.records[0].clone());
            TailViolation::Position
        }
        TailFault::Reordered => {
            page.records.swap(0, 1);
            TailViolation::Position
        }
        TailFault::Truncated => {
            page.records.pop().unwrap();
            TailViolation::Position
        }
        TailFault::OmittedReceipt => {
            let index = page
                .records
                .iter()
                .position(|(at, _)| *at == receipt)
                .unwrap();
            page.records.remove(index);
            TailViolation::Position
        }
        TailFault::AlteredCheckpoint => {
            let (_, bytes) = page
                .records
                .iter_mut()
                .find(|(at, _)| *at == announced)
                .unwrap();
            let mut altered = bytes.to_vec();
            altered[0] ^= 1;
            *bytes = altered.into();
            TailViolation::Payload
        }
        TailFault::ForeignStream => {
            archive = foreign.expect("The independent stream has the same certified end");
            TailViolation::SourceIdentity
        }
    };
    (page, archive, violation)
}

#[tokio::test]
async fn seeded_snapshot_tail() {
    let explicit = env::var_os("RTDB_DST_SCHEDULE");
    let seed = env_integer("RTDB_DST_SEED");
    let budget = env_integer("RTDB_DST_SEEDS");
    let require_coverage = explicit.is_none() && seed.is_none() && budget.is_none();
    let schedules = if let Some(path) = explicit {
        vec![serde_json::from_slice::<Schedule>(&fs::read(path).unwrap()).unwrap()]
    } else {
        let count = budget.unwrap_or(if seed.is_some() { 1 } else { DEFAULT_SEEDS });
        assert!((1..=MAX_SEEDS).contains(&count));
        let start = seed.unwrap_or(0);
        (start..start.checked_add(count).unwrap())
            .map(Schedule::from_seed)
            .collect()
    };
    let start = schedules[0].seed;
    let count = schedules.len();
    let expected =
        env::var_os("RTDB_DST_EXPECT_TRACE").map(|path| fs::read_to_string(path).unwrap());
    assert!(expected.is_none() || count == 1);
    let mut covered = BTreeSet::new();
    for schedule in schedules {
        assert_eq!(schedule.schema_version, 1);
        assert!((200..=1_000).contains(&schedule.takeover_tick));
        let mut trace = Trace {
            schedule,
            marks: Vec::new(),
        };
        let fault = tokio::time::timeout(TIMEOUT, Box::pin(run(&mut trace)))
            .await
            .expect("snapshot-plus-tail timed out");
        assert_eq!(trace.marks.last().unwrap().event, "trim_floor_checked");
        covered.insert((fault, trace.schedule.keep_one_stopped));
        trace.report("run").unwrap();
        if let Some(expected) = &expected {
            check_replay(trace.schedule.seed, expected, &trace.contents());
        }
    }
    if require_coverage {
        let required = TailFault::ALL
            .into_iter()
            .flat_map(|fault| [(fault, false), (fault, true)])
            .collect();
        assert_eq!(
            covered, required,
            "generated schedules missed a recovery disposition"
        );
    }
    println!(
        "DST_RESULT {}",
        serde_json::json!({
            "schema_version": 1, "suite": "rtdb-snapshot-tail", "status": "passed", "seed_first": start, "seed_count": count,
            "covered_dispositions": covered.len(), "execution_scope": "certified_snapshot_tail_native_wal",
        })
    );
}
