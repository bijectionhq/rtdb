use std::{env, fs, path::PathBuf, sync::Arc, time::Duration};

use bytes::Bytes;
use rtdb_stream_journal::{
    Epoch, Journal, JournalError, Lsn, StreamId, StreamJournal, VerifiedLeaf,
    testing::{self, FaultJournal},
};
use rtdb_format::journal::Record;
use rtdb_index::branches::{BranchIndex, store::{StorePage, StoreWrite}};
use rtdb_tx::transact::{Op, Receipt, Transact, TransactionRecord};
use rtdb_types::{
    AnomalyCategory, Timestamp,
    rtdb_v1::{At, Layer, MAIN_BRANCH},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::sync::Mutex;

use super::{Cluster, DATABASE, DRIFT, LEASE, SIGNED_PRINCIPALS, live, store_write, watch_receiver};
use crate::{
    journal::{Stream, next},
    multi::{
        MultiDatabase, Role, StoreVersionHoldKey, StoreVersionHoldReply, StoreVersionHoldRequest, WritePipeline,
        deferred::Announcement, store_hold::StoreReadPoint,
    },
};

mod checkpoint_handoff;
mod oracle;
mod generated;
mod prepared_history;
mod snapshot_tail;

use oracle::{ExpectedReceipt, Layout, Model, Mutation};

const SCHEDULE_VERSION: u8 = 2;
const DEFAULT_SEEDS: u64 = 16;
const MAX_SEEDS: u64 = 4_096;
const TIMEOUT: Duration = Duration::from_secs(30);
const APPLICATION: &str = "application";
const HOLD: [u8; 16] = [7; 16];
const READER: [u8; 32] = [1; 32];

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
enum Reply {
    Delivered,
    Lost,
    HolderCrash,
    LostAfterTakeover,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
enum KeeperFault {
    Healthy,
    ReplaceOne,
    RestartAll,
    LeaveOneStopped,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct Workload {
    boot: Vec<Mutation>,
    historical: Vec<Mutation>,
    chosen: Vec<Mutation>,
    probe: Vec<Mutation>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct Schedule {
    schema_version: u8,
    seed: u64,
    reply: Reply,
    keeper_fault: KeeperFault,
    keeper_slot: usize,
    refuse_without_quorum: bool,
    store_hold_released_first: bool,
    takeover_tick: u64,
    historical_layout: Layout,
    fresh_layout: Layout,
    reopened_layout: Layout,
    workload: Workload,
}

impl Schedule {
    fn from_seed(seed: u64) -> Self {
        let data = mix(seed ^ 0x726f_7773_0000_0001);
        let layout = mix(seed ^ 0x7265_6164_0000_0002);
        let timing = mix(seed ^ 0x7469_6d65_0000_0003);
        let value = |key: &str, choice: u64| Mutation {
            key: key.to_owned(), value: Some(format!("{choice:016x}")),
        };
        let deleted = Mutation { key: "model/a".to_owned(), value: None };
        Self {
            schema_version: SCHEDULE_VERSION,
            seed,
            reply: match seed % 4 {
                0 => Reply::Delivered,
                1 => Reply::Lost,
                2 => Reply::HolderCrash,
                _ => Reply::LostAfterTakeover,
            },
            keeper_fault: match (seed / 4) % 4 {
                0 => KeeperFault::Healthy,
                1 => KeeperFault::ReplaceOne,
                2 => KeeperFault::RestartAll,
                _ => KeeperFault::LeaveOneStopped,
            },
            keeper_slot: (mix(seed ^ 0x6b65_6570_0000_0004) % 3) as usize,
            refuse_without_quorum: (seed % 4 + seed / 4) % 3 == 1,
            store_hold_released_first: (seed / 16) % 2 == 1,
            takeover_tick: 300 + timing % 64,
            historical_layout: Layout::from_seed(layout),
            fresh_layout: Layout::from_seed(layout >> 2),
            reopened_layout: Layout::from_seed(layout >> 4),
            workload: Workload {
                boot: vec![value("model/a", data), value("model/m", !data), value("other/outside-read", data)],
                historical: vec![value("model/b", data.rotate_left(11))],
                chosen: vec![
                    if data % 2 == 0 { deleted } else { value("model/a", data.rotate_left(22)) },
                    value("model/b", data.rotate_left(33)),
                    value("model/c", data.rotate_left(44)),
                ],
                probe: vec![value("model/p", data.rotate_left(55))],
            },
        }
    }
}

fn mix(seed: u64) -> u64 {
    let first = (seed ^ (seed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    let second = (first ^ (first >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    second ^ (second >> 31)
}

#[derive(Debug, Eq, PartialEq, Serialize)]
struct Event {
    seq: u64,
    tick: u64,
    event: &'static str,
    actor: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    operation_id: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    cause: Option<u64>,
    stream: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    epoch: Option<u64>,
    position: u64,
}

struct Recorder {
    schedule: Schedule,
    tick: u64,
    events: Vec<Event>,
}

impl Recorder {
    fn new(schedule: Schedule) -> Self {
        Self { schedule, tick: 10, events: Vec::new() }
    }

    fn record(
        &mut self,
        event: &'static str,
        actor: &'static str,
        operation: Option<(&'static str, Option<u64>)>,
        epoch: Option<Epoch>,
        position: Lsn,
    ) -> u64 {
        let seq = self.events.len() as u64 + 1;
        self.events.push(Event {
            seq,
            tick: self.tick,
            event,
            actor,
            operation_id: operation.map(|(id, _)| id),
            cause: operation.and_then(|(_, cause)| cause),
            stream: APPLICATION,
            epoch: epoch.map(|epoch| epoch.0),
            position: position.0,
        });
        seq
    }

    fn report(&self, name: &str) -> std::io::Result<()> {
        let Some(dir) = env::var_os("RTDB_DST_ARTIFACTS").map(PathBuf::from) else {
            return Ok(());
        };
        fs::create_dir_all(&dir)?;
        let title = format!("rtdb-multi-{}-{name}", self.schedule.seed);
        fs::write(dir.join(format!("{title}.schedule.json")), serde_json::to_vec_pretty(&self.schedule)?)?;
        fs::write(dir.join(format!("{title}.jsonl")), self.json_lines())
    }

    fn json_lines(&self) -> String {
        let mut lines = String::new();
        for event in &self.events {
            lines.push_str(&serde_json::to_string(event).unwrap());
            lines.push('\n');
        }
        lines
    }
}

impl Drop for Recorder {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!(
                "RTDB DST seed {}. Replay with RTDB_DST_SEED={} or its exact schedule. Last completed observations:\n{}",
                self.schedule.seed,
                self.schedule.seed,
                self.json_lines()
            );
            if let Err(error) = self.report("failure") {
                eprintln!("could not save RTDB DST failure artifacts: {error}");
            }
        }
    }
}

async fn run(recorder: &mut Recorder) {
    let schedule = recorder.schedule.clone();
    let spare_count = if schedule.keeper_fault == KeeperFault::ReplaceOne { 3 } else { 0 };
    let options = testing::Options::new(SIGNED_PRINCIPALS).seed(schedule.seed).spares(spare_count);
    let mut keepers = testing::Cluster::in_memory(options).await.unwrap();
    let observer = StreamJournal::for_cluster(&keepers, SIGNED_PRINCIPALS[2]).unwrap();
    let holder_journal = Arc::new(StreamJournal::for_cluster(&keepers, SIGNED_PRINCIPALS[0]).unwrap());
    let stream = holder_journal.create(testing::genesis(&keepers, 1)).await.unwrap();
    let cluster = Cluster::new();
    let faults = Arc::new(FaultJournal::new(holder_journal.clone()));
    let mut holder =
        cluster.node_on(DATABASE, stream, 1, holder_journal.clone()).with_history_journal(holder_journal.clone());
    holder.stream.set_test_journal(faults.clone());
    holder.create().await.unwrap();
    let old_epoch = Epoch(1);
    assert_eq!(holder.tick(&live(1)).await.unwrap(), Role::Writer(old_epoch));

    let mut model = Model::default();
    let boot = schedule.workload.boot.as_slice();
    recorder.tick = 20;
    cluster.at(recorder.tick as i64);
    let boot_receipt = expected_receipt(&observer, stream, 1, recorder.tick).await;
    check_receipt(boot_receipt, &holder.transact(&transaction(1, boot)).await.unwrap(), false);
    model.commit(boot_receipt, boot);
    let checkpoint_through = observer.head(stream).await.unwrap();
    holder.checkpoint(Vec::new()).await.unwrap();
    let initial = observer.retained_prefix(stream).await.unwrap();
    assert!(initial.checkpoint.is_some());
    assert_eq!(initial.floor, next(checkpoint_through).unwrap(), "initial checkpoint did not install its captured cut");
    recorder.record("checkpoint_installed", "holder", None, Some(old_epoch), initial.floor);

    let historical = schedule.workload.historical.as_slice();
    recorder.tick = 40;
    cluster.at(recorder.tick as i64);
    let old_receipt = expected_receipt(&observer, stream, 2, recorder.tick).await;
    check_receipt(old_receipt, &holder.transact(&transaction(2, historical)).await.unwrap(), false);
    model.commit(old_receipt, historical);
    let historical_pages = model.pages(old_receipt.cut, schedule.historical_layout);
    let old = old_receipt.cut.basis;
    holder.hold_journal(HOLD, initial.floor, None).await.unwrap();
    let retain = StoreVersionHoldRequest::Retain { basis: old, expires_at: Timestamp(10_000), change_history: true };
    let StoreVersionHoldReply::Held(hold) = holder.store_version_hold(READER, retain).await.unwrap() else {
        panic!("historical watch hold was not established")
    };
    recorder.record("historical_hold_admitted", "reader", None, Some(old_epoch), Lsn(old.position()));

    let mutations = schedule.workload.chosen.as_slice();
    recorder.tick = 60;
    cluster.at(recorder.tick as i64);
    let request = transaction(3, mutations);
    let chosen_receipt = expected_receipt(&observer, stream, 3, recorder.tick).await;
    let expected = Lsn(chosen_receipt.cut.basis.position());
    let gate = faults.gate_append_reply(stream, old_epoch, expected);
    let journal_codec = holder.stream.clone();
    let mut holder = Some(Arc::new(WritePipeline::start(Arc::new(Mutex::new(holder)))));
    let holder_task = holder.as_ref().unwrap().clone();
    let submitted_request = request.clone();
    let mut submitted = Some(Box::pin(async move { holder_task.transact(submitted_request).await }));
    let issued = recorder.record("append_issued", "holder", Some(("write-3", None)), Some(old_epoch), expected);
    let mut paused = Some(tokio::select! {
        result = submitted.as_mut().unwrap() => panic!("write returned before its journal reply gate: {result:?}"),
        paused = gate.reached() => paused.unwrap(),
    });
    assert_eq!(paused.as_ref().unwrap().result(), &Ok(expected), "the actual append must reach quorum");
    let (chosen_leaf, encoded) = chosen_record(&observer, stream, expected).await;
    assert_eq!(chosen_leaf.writer_epoch, old_epoch);
    check_chosen_request(&journal_codec, expected, &encoded, chosen_receipt, &request).await;
    model.commit(chosen_receipt, mutations);
    let chosen = recorder.record("chosen", "journal", Some(("write-3", Some(issued))), Some(old_epoch), expected);

    match schedule.reply {
        Reply::Delivered => {
            paused.take().unwrap().deliver();
            check_receipt(chosen_receipt, &submitted.take().unwrap().await.unwrap(), false);
            recorder.record("reply_delivered", "client", Some(("write-3", Some(chosen))), Some(old_epoch), expected);
        }
        Reply::Lost => {
            paused.take().unwrap().drop_reply();
            assert_eq!(submitted.take().unwrap().await.unwrap_err().category, AnomalyCategory::Interrupted);
            recorder.record("reply_dropped", "client", Some(("write-3", Some(chosen))), Some(old_epoch), expected);
        }
        Reply::HolderCrash => {
            drop(submitted.take());
            drop(holder.take());
            paused.take().unwrap().drop_reply();
            recorder.record("holder_crashed", "holder", Some(("write-3", Some(chosen))), Some(old_epoch), expected);
        }
        Reply::LostAfterTakeover => {
            isolate(&keepers, SIGNED_PRINCIPALS[0]);
            recorder.record("holder_partitioned", "holder", Some(("write-3", Some(chosen))), Some(old_epoch), expected);
        }
    }

    let authority = keepers.journal(SIGNED_PRINCIPALS[2]).unwrap();
    let (_, ensemble) = authority.verified_authority(stream).await.unwrap();
    let selected_keeper = ensemble[schedule.keeper_slot];
    match schedule.keeper_fault {
        KeeperFault::Healthy => {}
        KeeperFault::ReplaceOne => {
            keepers.lose(&[selected_keeper]).await.unwrap();
            let report = keepers.repair_now(selected_keeper).await.unwrap();
            assert_eq!(report.pending(), 0, "keeper repair remains pending: {report:?}");
            let (_, after) = authority.verified_authority(stream).await.unwrap();
            assert!(!after.contains(&selected_keeper), "application still names the lost keeper: {report:?}");
            assert_eq!(ensemble.iter().filter(|keeper| !after.contains(keeper)).count(), 1);
            recorder.record("keeper_repaired", "journal", Some(("write-3", Some(chosen))), Some(old_epoch), expected);
        }
        KeeperFault::RestartAll => {
            super::restart_keepers(&mut keepers).await;
            recorder.record("keeper_media_reopened", "journal", Some(("write-3", Some(chosen))), Some(old_epoch), expected);
        }
        KeeperFault::LeaveOneStopped => {
            keepers.stop(selected_keeper).await.unwrap();
            recorder.record("keeper_stopped", "journal", Some(("write-3", Some(chosen))), Some(old_epoch), expected);
        }
    }
    let after_fault = StreamJournal::for_cluster(&keepers, SIGNED_PRINCIPALS[2]).unwrap();
    assert_eq!(chosen_record(&after_fault, stream, expected).await.0, chosen_leaf);
    recorder.record("chosen_after_fault", "journal", Some(("write-3", Some(chosen))), Some(old_epoch), expected);

    recorder.tick = schedule.takeover_tick;
    cluster.at(recorder.tick as i64);
    if schedule.refuse_without_quorum {
        let before = observer.head(stream).await.unwrap();
        isolate(&keepers, SIGNED_PRINCIPALS[1]);
        let mut isolated = cluster.signed_node(&keepers, stream, 2);
        assert_eq!(isolated.tick(&live(2)).await.unwrap_err().code, "rtdb/journal-unavailable");
        assert_eq!(isolated.role(), Role::Follower);
        assert_eq!(observer.head(stream).await.unwrap(), before);
        recorder.record("no_keeper_quorum", "successor", None, None, before);
        keepers.heal();
        if schedule.reply == Reply::LostAfterTakeover {
            isolate(&keepers, SIGNED_PRINCIPALS[0]);
        }
        recorder.record("keeper_quorum_restored", "successor", None, None, before);
    }
    let mut successor = cluster.signed_node(&keepers, stream, 2);
    let mut role = successor.tick(&live(2)).await.unwrap();
    if schedule.keeper_fault == KeeperFault::ReplaceOne && role == Role::Follower {
        recorder.record("competing_seal_observed", "successor", None, None, successor.state().head);
        recorder.tick += (LEASE + DRIFT + 1) as u64;
        cluster.at(recorder.tick as i64);
        role = successor.tick(&live(2)).await.unwrap();
    }
    let Role::Writer(new_epoch) = role else {
        panic!("cold successor did not become writer after the governing leases expired")
    };
    assert!(new_epoch.0 > old_epoch.0);
    recorder.record("writer_activated", "successor", None, Some(new_epoch), successor.state().head);

    if let Some(reply) = paused.take() {
        reply.drop_reply();
        assert_eq!(submitted.take().unwrap().await.unwrap_err().category, AnomalyCategory::Interrupted);
        recorder.record("reply_dropped", "client", Some(("write-3", Some(chosen))), Some(old_epoch), expected);
    }

    let successor = Arc::new(Mutex::new(successor));
    let writes = WritePipeline::start(successor.clone());
    let before_retry = observer.head(stream).await.unwrap();
    let receipt = writes.transact(request).await.unwrap();
    check_receipt(chosen_receipt, &receipt, true);
    assert_eq!(
        writes.transact(store_write(3, b"model/unexpected", Some(b"different"))).await.unwrap_err().code,
        "rtdb/idempotency-key"
    );
    assert_eq!(observer.head(stream).await.unwrap(), before_retry, "replay must not append a second effect");
    recorder.record("retry_recovered", "successor", Some(("write-3", Some(chosen))), Some(new_epoch), expected);

    let mut local = successor.lock().await;
    assert_eq!(
        local.store_version_hold(READER, StoreVersionHoldRequest::Reopen(hold.key)).await.unwrap(),
        StoreVersionHoldReply::Held(hold)
    );
    let read_id = [9; 16];
    let receiver = watch_receiver(8);
    let turn = local
        .enter_held_store_turn(StoreReadPoint::Read(At::Exactly(old)), READER, hold.key, read_id, receiver)
        .await
        .unwrap();
    assert_eq!(turn.basis(), old);
    let observed = store_pages(&mut local, At::Exactly(old), schedule.historical_layout).await;
    assert_eq!(oracle::check_pages(&observed, &historical_pages), Ok(()), "historical pages: {observed:?}");
    local.check_local_store_basis(old, &[], Some(&turn)).await.unwrap();
    drop(turn);
    local.finish_held_store_watch(StoreVersionHoldKey { basis: old, id: read_id }, READER, receiver).await.unwrap();
    drop(local);
    recorder.record("historical_read", "reader", None, Some(new_epoch), Lsn(old.position()));
    writes.confirm_read().await.unwrap();
    let observed = store_pages(&mut *successor.lock().await, At::Latest, schedule.fresh_layout).await;
    let expected_pages = model.pages(chosen_receipt.cut, schedule.fresh_layout);
    assert_eq!(oracle::check_pages(&observed, &expected_pages), Ok(()), "fresh pages: {observed:?}");
    recorder.record("fresh_read", "successor", None, Some(new_epoch), expected);

    let mut local = successor.lock().await;
    let through = observer.head(stream).await.unwrap();
    let capture = local.capture_checkpoint(1).await.unwrap().unwrap();
    assert_eq!(capture.through(), through);
    let prepared = local.checkpoint_builder().build(capture).await.unwrap();
    assert!(matches!(local.announce_checkpoint(prepared).await.unwrap(), Announcement::Retained(_)));
    assert_eq!(
        oracle::check_hold(&observer.retained_prefix(stream).await.unwrap(), initial.floor),
        Ok(()),
        "trim crossed the protected suffix"
    );
    recorder.record("checkpoint_retained", "successor", None, Some(new_epoch), through);

    if schedule.store_hold_released_first {
        assert_eq!(
            local.store_version_hold(READER, StoreVersionHoldRequest::Release(hold.key)).await.unwrap(),
            StoreVersionHoldReply::Released(hold.key)
        );
        assert_eq!(oracle::check_hold(&observer.retained_prefix(stream).await.unwrap(), initial.floor), Ok(()));
        local.unhold_journal(HOLD).await.unwrap();
    } else {
        local.unhold_journal(HOLD).await.unwrap();
        assert_eq!(
            local.store_version_hold(READER, StoreVersionHoldRequest::Reopen(hold.key)).await.unwrap(),
            StoreVersionHoldReply::Held(hold)
        );
        assert_eq!(oracle::check_hold(&observer.retained_prefix(stream).await.unwrap(), initial.floor), Ok(()));
        assert_eq!(
            local.store_version_hold(READER, StoreVersionHoldRequest::Release(hold.key)).await.unwrap(),
            StoreVersionHoldReply::Released(hold.key)
        );
    }
    recorder.record("holds_released", "successor", None, Some(new_epoch), initial.floor);
    assert!(
        local.checkpoint_retained_suffix(1).await.unwrap().is_some(),
        "eligible checkpoint should install after release"
    );
    let after_trim = observer.retained_prefix(stream).await.unwrap();
    let suffix = observer.read(stream, after_trim.floor, 64, Duration::ZERO).await.unwrap();
    assert_eq!(
        oracle::check_reclaim(&after_trim, through, local.state().retained_bytes(), &suffix.records), Ok(()),
        "checkpoint cut {through:?}, retained prefix {after_trim:?}"
    );
    assert!(local.checkpoint_retained_suffix(u64::MAX).await.unwrap().is_none());
    assert_eq!(observer.retained_prefix(stream).await.unwrap(), after_trim);
    drop(local);
    recorder.record("trimmed", "journal", None, Some(new_epoch), after_trim.floor);

    let probe = schedule.workload.probe.as_slice();
    let probe_receipt = expected_receipt(&observer, stream, 4, recorder.tick).await;
    check_receipt(probe_receipt, &writes.transact(transaction(4, probe)).await.unwrap(), false);
    model.commit(probe_receipt, probe);
    recorder.record("healthy_core_committed", "successor", None, Some(new_epoch), Lsn(probe_receipt.cut.basis.position()));
    let mut reopened = cluster.signed_node(&keepers, stream, 3);
    let observed = store_pages(&mut reopened, At::Latest, schedule.reopened_layout).await;
    let expected_pages = model.pages(probe_receipt.cut, schedule.reopened_layout);
    assert_eq!(oracle::check_pages(&observed, &expected_pages), Ok(()), "cold pages: {observed:?}");
    let status = reopened.tx_status(&[3; 16]).await.unwrap();
    assert_eq!(status.basis, chosen_receipt.cut.basis);
    assert_eq!(status.system_time, chosen_receipt.cut.system_time);
    recorder.record("cold_reopen", "reader", None, Some(new_epoch), reopened.state().head);
    if schedule.reply == Reply::LostAfterTakeover {
        keepers.heal();
    }
    let before_stale = observer.head(stream).await.unwrap();
    let stale =
        holder_journal.append(stream, old_epoch, next(before_stale).unwrap(), vec![Bytes::from_static(b"stale")]).await;
    assert_eq!(
        stale,
        Err(JournalError::Fenced { current: new_epoch }),
        "an old writer must be fenced at the current journal head"
    );
    assert_eq!(observer.head(stream).await.unwrap(), before_stale);
    recorder.record("stale_writer_fenced", "journal", None, Some(new_epoch), before_stale);
    writes.shutdown().await.unwrap();
    drop(holder);
    keepers.shutdown().await.unwrap();
}

fn isolate(keepers: &testing::Cluster, principal: &str) {
    for keeper in keepers.keepers() {
        keepers.partition(principal, keeper);
    }
}

fn transaction(key: u8, mutations: &[Mutation]) -> Transact {
    let mut request = store_write(key, b"unused", None);
    let [Op::Store(append)] = request.ops.as_mut_slice() else { unreachable!("Store request") };
    append.writes = mutations.iter().map(|mutation| StoreWrite {
        key: mutation.key.as_bytes().to_vec(),
        value: mutation.value.as_ref().map(|value| value.as_bytes().to_vec()),
        key_stamp: None,
        value_stamp: None,
    }).collect();
    request
}

async fn expected_receipt(observer: &StreamJournal, stream: StreamId, key: u8, tick: u64) -> ExpectedReceipt {
    let position = next(observer.head(stream).await.unwrap()).unwrap();
    ExpectedReceipt::new(key, position, Timestamp(tick as i64))
}

fn check_receipt(expected: ExpectedReceipt, actual: &Receipt, replayed: bool) {
    assert_eq!(expected.check(actual, replayed), Ok(()), "expected {expected:?}, observed {actual:?}");
}

async fn check_chosen_request(codec: &Stream, at: Lsn, bytes: &[u8], receipt: ExpectedReceipt, request: &Transact) {
    let entry = codec.decode(at, bytes).await.unwrap();
    let Record::Tx { payload, .. } = entry.record else { panic!("chosen record is not a transaction") };
    let TransactionRecord::Tx(resolved) = TransactionRecord::decode(&payload).unwrap() else { panic!("chosen record is not an original transaction") };
    let (key, clock, _) = resolved.admission();
    assert_eq!(key, [receipt.key; 16]);
    assert_eq!(clock, receipt.cut.system_time);
    let observed = resolved.canonical_request().unwrap().decode().unwrap();
    assert_eq!(observed.key, request.key);
    assert_eq!(observed.store_append().unwrap().writes, request.store_append().unwrap().writes);
}

async fn chosen_record(journal: &StreamJournal, stream: StreamId, at: Lsn) -> (VerifiedLeaf, Bytes) {
    let observed = journal.head(stream).await.unwrap();
    assert!(observed.0 >= at.0);
    let proof = journal.inclusion(stream, at, observed).await.unwrap();
    let chosen = proof.verify(journal.anchor()).unwrap();
    assert_eq!(chosen.stream, stream);
    assert_eq!(chosen.at, at);
    let page = journal.read(stream, at, 1, Duration::ZERO).await.unwrap();
    let [(position, bytes)] = page.records.as_slice() else { panic!("chosen bytes missing from the journal") };
    assert_eq!(*position, at);
    let digest: [u8; 32] = Sha256::digest(bytes).into();
    assert_eq!(chosen.payload_sha256, digest);
    (chosen, bytes.clone())
}

async fn store_pages(database: &mut MultiDatabase, at: At, layout: Layout) -> Vec<StorePage> {
    index_pages(database.fresh_index().await.unwrap(), at, layout)
}

fn index_pages(index: &BranchIndex, at: At, layout: Layout) -> Vec<StorePage> {
    let time = index.head().system_time;
    let view = index.view(MAIN_BRANCH, at, Layer::Merged, time).unwrap();
    let mut request = layout.request();
    let mut pages = Vec::new();
    for _ in 0..16 {
        let page = view.store_page(&request).unwrap();
        request.after.clone_from(&page.resume);
        pages.push(page);
        if request.after.is_none() {
            return pages;
        }
    }
    panic!("Store scan did not exhaust its pages: {pages:?}")
}

async fn run_schedule(schedule: Schedule, mode: &str) -> String {
    assert_eq!(schedule.schema_version, SCHEDULE_VERSION, "unsupported RTDB DST schedule version");
    assert!(schedule.keeper_slot < 3, "invalid keeper slot");
    assert!((200..=1_000).contains(&schedule.takeover_tick), "invalid takeover tick");
    let mut recorder = Recorder::new(schedule);
    tokio::time::timeout(TIMEOUT, Box::pin(run(&mut recorder))).await.expect("RTDB DST history stalled");
    recorder.report(mode).unwrap();
    recorder.json_lines()
}

fn env_integer(key: &str) -> Option<u64> {
    env::var(key).ok().map(|value| value.parse().unwrap_or_else(|_| panic!("invalid {key}: {value}")))
}

#[tokio::test]
async fn seeded_takeover_and_trim() {
    let schedules = if let Some(path) = env::var_os("RTDB_DST_SCHEDULE") {
        vec![serde_json::from_slice::<Schedule>(&fs::read(path).unwrap()).unwrap()]
    } else {
        let seed = env_integer("RTDB_DST_SEED");
        let count = env_integer("RTDB_DST_SEEDS").unwrap_or(if seed.is_some() { 1 } else { DEFAULT_SEEDS });
        assert!((1..=MAX_SEEDS).contains(&count), "invalid RTDB DST seed budget");
        let first = seed.unwrap_or(0);
        let end = first.checked_add(count).expect("RTDB DST seed range overflow");
        (first..end).map(Schedule::from_seed).collect()
    };
    let first = schedules[0].seed;
    let count = schedules.len();
    let expected_trace = env::var_os("RTDB_DST_EXPECT_TRACE").map(|path| fs::read_to_string(path).unwrap());
    assert!(expected_trace.is_none() || count == 1, "an expected trace applies to a single schedule");
    for (index, schedule) in schedules.into_iter().enumerate() {
        let observations = run_schedule(schedule.clone(), "run").await;
        if let Some(expected) = &expected_trace {
            check_replay(schedule.seed, expected, &observations);
        }
        if index == 0 || index == 3 {
            let seed = schedule.seed;
            let replay = run_schedule(schedule, "replay").await;
            check_replay(seed, &observations, &replay);
        }
    }
    println!(
        "DST_RESULT {}",
        serde_json::json!({
            "schema_version": 1, "suite": "rtdb-multi", "status": "passed",
            "seed_first": first, "seed_count": count,
            "schedule_version": SCHEDULE_VERSION, "execution_scope": "scripted_protocol_native_wal",
        })
    );
}

fn check_replay(seed: u64, expected: &str, observed: &str) {
    let expected: Vec<_> = expected.split('\n').collect();
    let observed: Vec<_> = observed.split('\n').collect();
    for index in 0..expected.len().max(observed.len()) {
        assert_eq!(expected.get(index), observed.get(index), "RTDB DST replay diverged at event {} for seed {seed}", index + 1);
    }
}
