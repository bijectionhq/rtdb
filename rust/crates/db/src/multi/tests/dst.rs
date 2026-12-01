use std::{env, fs, path::PathBuf, sync::Arc, time::Duration};

use bytes::Bytes;
use rtdb_stream_journal::{
    Epoch, Journal, JournalError, Lsn, StreamId, StreamJournal, VerifiedLeaf,
    testing::{self, FaultJournal},
};
use rtdb_tx::transact::Outcome;
use rtdb_types::{
    AnomalyCategory, Timestamp,
    rtdb_v1::{At, Basis, Layer, MAIN_BRANCH},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::sync::Mutex;

use super::{Cluster, DATABASE, DRIFT, LEASE, SIGNED_PRINCIPALS, live, store_write, watch_receiver};
use crate::{
    journal::next,
    multi::{
        MultiDatabase, Role, StoreVersionHoldKey, StoreVersionHoldReply, StoreVersionHoldRequest, WritePipeline,
        deferred::Announcement, store_hold::StoreReadPoint,
    },
};

const SCHEMA_VERSION: u8 = 1;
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
#[serde(deny_unknown_fields)]
struct Schedule {
    schema_version: u8,
    seed: u64,
    reply: Reply,
    keeper_repair: bool,
    store_hold_released_first: bool,
}

impl Schedule {
    fn from_seed(seed: u64) -> Self {
        Self {
            schema_version: SCHEMA_VERSION,
            seed,
            reply: match seed % 4 {
                0 => Reply::Delivered,
                1 => Reply::Lost,
                2 => Reply::HolderCrash,
                _ => Reply::LostAfterTakeover,
            },
            keeper_repair: (seed / 4) % 2 == 1,
            store_hold_released_first: (seed / 8) % 2 == 1,
        }
    }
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
    let schedule = recorder.schedule;
    let options = testing::Options::new(SIGNED_PRINCIPALS).seed(schedule.seed).spares(1);
    let mut keepers = testing::Cluster::in_memory(options).await.unwrap();
    let observer = StreamJournal::for_cluster(&keepers, SIGNED_PRINCIPALS[2]).unwrap();
    let holder_journal = Arc::new(StreamJournal::for_cluster(&keepers, SIGNED_PRINCIPALS[0]).unwrap());
    let stream = holder_journal.create(testing::genesis(&keepers, 1)).await.unwrap();
    let cluster = Cluster::new();
    let faults = Arc::new(FaultJournal::new(holder_journal.clone()));
    let mut holder =
        cluster.node_on(DATABASE, stream, 1, holder_journal.clone()).with_history_journal(holder_journal.clone());
    holder.stream.set_test_journal(faults.clone());
    holder.clock = Arc::new(|| Timestamp(10));
    holder.create().await.unwrap();
    let old_epoch = Epoch(1);
    assert_eq!(holder.tick(&live(1)).await.unwrap(), Role::Writer(old_epoch));

    holder.transact(&store_write(1, b"boot", Some(b"checkpoint base"))).await.unwrap();
    holder.checkpoint(Vec::new()).await.unwrap();
    let initial = observer.retained_prefix(stream).await.unwrap();
    assert!(initial.checkpoint.is_some());
    recorder.record("checkpoint_installed", "holder", None, Some(old_epoch), initial.floor);

    let old = holder.transact(&store_write(2, b"x", Some(b"old"))).await.unwrap().basis;
    holder.hold_journal(HOLD, initial.floor, None).await.unwrap();
    let retain = StoreVersionHoldRequest::Retain { basis: old, expires_at: Timestamp(10_000), change_history: true };
    let StoreVersionHoldReply::Held(hold) = holder.store_version_hold(READER, retain).await.unwrap() else {
        panic!("historical watch hold was not established")
    };
    recorder.record("historical_hold_admitted", "reader", None, Some(old_epoch), Lsn(old.position()));

    let request = store_write(3, b"x", Some(b"new"));
    let expected = next(observer.head(stream).await.unwrap()).unwrap();
    let gate = faults.gate_append_reply(stream, old_epoch, expected);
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
    let chosen_leaf = chosen_record(&observer, stream, expected).await;
    assert_eq!(chosen_leaf.writer_epoch, old_epoch);
    let chosen = recorder.record("chosen", "journal", Some(("write-3", Some(issued))), Some(old_epoch), expected);

    let mut delivered = None;
    match schedule.reply {
        Reply::Delivered => {
            paused.take().unwrap().deliver();
            delivered = Some(submitted.take().unwrap().await.unwrap());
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
            for keeper in keepers.keepers() {
                keepers.partition(SIGNED_PRINCIPALS[0], keeper);
            }
            recorder.record("holder_partitioned", "holder", Some(("write-3", Some(chosen))), Some(old_epoch), expected);
        }
    }

    if schedule.keeper_repair {
        let repair_observer = keepers.journal(SIGNED_PRINCIPALS[2]).unwrap();
        let (_, before) = repair_observer.verified_authority(stream).await.unwrap();
        let removed = before[0];
        keepers.lose(&[removed]).await.unwrap();
        let report = keepers.repair_now(removed).await.unwrap();
        assert_eq!(report.pending(), 0, "keeper repair remains pending: {report:?}");
        let (_, after) = repair_observer.verified_authority(stream).await.unwrap();
        assert!(!after.contains(&removed), "application still names the lost keeper: {report:?}");
        assert_eq!(before.iter().filter(|keeper| !after.contains(keeper)).count(), 1);
        assert_eq!(chosen_record(&observer, stream, expected).await, chosen_leaf);
        recorder.record("keeper_repaired", "journal", Some(("write-3", Some(chosen))), Some(old_epoch), expected);
    }

    recorder.tick = 300 + schedule.seed % 64;
    cluster.at(recorder.tick as i64);
    let mut successor = cluster.signed_node(&keepers, stream, 2);
    let mut role = successor.tick(&live(2)).await.unwrap();
    if schedule.keeper_repair && role == Role::Follower {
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

    let successor = Arc::new(Mutex::new(successor));
    let writes = WritePipeline::start(successor.clone());
    let receipt = writes.transact(request).await.unwrap();
    assert_eq!(receipt.outcome, Outcome::Then);
    assert!(receipt.replayed, "chosen write must be replayed instead of applied twice");
    let chosen_position = successor.lock().await.state().coordinates.position(expected).unwrap();
    assert_eq!(receipt.basis.position(), chosen_position);
    if let Some(delivered) = delivered {
        assert_eq!(delivered.basis, receipt.basis);
        assert_eq!(delivered.outcome, receipt.outcome);
        assert_eq!(delivered.system_time, receipt.system_time);
    }
    assert_eq!(observer.head(stream).await.unwrap(), before_stale, "replay must not append a second effect");
    assert_eq!(
        writes.transact(store_write(3, b"x", Some(b"different"))).await.unwrap_err().code,
        "rtdb/idempotency-key"
    );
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
    assert_eq!(store_value(&mut local, At::Exactly(old), b"x").await, (old, Some(b"old".to_vec())));
    local.check_local_store_basis(old, Some(&turn)).await.unwrap();
    drop(turn);
    local.finish_held_store_watch(StoreVersionHoldKey { basis: old, id: read_id }, READER, receiver).await.unwrap();
    drop(local);
    recorder.record("historical_read", "reader", None, Some(new_epoch), Lsn(old.position()));
    writes.confirm_read().await.unwrap();
    assert_eq!(
        store_value(&mut *successor.lock().await, At::Latest, b"x").await,
        (receipt.basis, Some(b"new".to_vec()))
    );
    recorder.record("fresh_read", "successor", None, Some(new_epoch), expected);

    let mut local = successor.lock().await;
    let capture = local.capture_checkpoint(1).await.unwrap().unwrap();
    let through = capture.through();
    let prepared = local.checkpoint_builder().build(capture).await.unwrap();
    assert!(matches!(local.announce_checkpoint(prepared).await.unwrap(), Announcement::Retained(_)));
    assert_eq!(
        observer.retained_prefix(stream).await.unwrap().floor,
        initial.floor,
        "trim crossed the protected suffix"
    );
    recorder.record("checkpoint_retained", "successor", None, Some(new_epoch), through);

    if schedule.store_hold_released_first {
        assert_eq!(
            local.store_version_hold(READER, StoreVersionHoldRequest::Release(hold.key)).await.unwrap(),
            StoreVersionHoldReply::Released(hold.key)
        );
        assert_eq!(observer.retained_prefix(stream).await.unwrap().floor, initial.floor);
        local.unhold_journal(HOLD).await.unwrap();
    } else {
        local.unhold_journal(HOLD).await.unwrap();
        assert_eq!(
            local.store_version_hold(READER, StoreVersionHoldRequest::Reopen(hold.key)).await.unwrap(),
            StoreVersionHoldReply::Held(hold)
        );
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
    assert_eq!(after_trim.floor, next(through).unwrap(), "trim must advance to exactly the selected checkpoint");
    assert_eq!(
        local.state().retained_bytes(),
        after_trim.retained_bytes,
        "keeper and database must agree on retained bytes"
    );
    let suffix = observer.read(stream, after_trim.floor, 64, Duration::ZERO).await.unwrap();
    assert_eq!(suffix.records.last().map(|(position, _)| *position), Some(after_trim.head));
    let remaining_bytes = suffix.records.iter().map(|(_, record)| record.len() as u64).sum();
    assert_eq!(after_trim.retained_bytes, Some(remaining_bytes));
    assert!(local.checkpoint_retained_suffix(u64::MAX).await.unwrap().is_none());
    assert_eq!(observer.retained_prefix(stream).await.unwrap(), after_trim);
    drop(local);
    recorder.record("trimmed", "journal", None, Some(new_epoch), after_trim.floor);

    let probe = writes.transact(store_write(4, b"probe", Some(b"live"))).await.unwrap();
    assert_eq!(probe.outcome, Outcome::Then);
    let mut reopened = cluster.signed_node(&keepers, stream, 3);
    assert_eq!(store_value(&mut reopened, At::Latest, b"probe").await, (probe.basis, Some(b"live".to_vec())));
    assert_eq!(reopened.tx_status(&[3; 16]).await.unwrap().basis, receipt.basis);
    recorder.record("cold_reopen", "reader", None, Some(new_epoch), reopened.state().head);
    writes.shutdown().await.unwrap();
    drop(holder);
    keepers.shutdown().await.unwrap();
}

async fn chosen_record(journal: &StreamJournal, stream: StreamId, at: Lsn) -> VerifiedLeaf {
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
    chosen
}

async fn store_value(database: &mut MultiDatabase, at: At, key: &[u8]) -> (Basis, Option<Vec<u8>>) {
    let index = database.fresh_index().await.unwrap();
    let time = index.head().system_time;
    let view = index.view(MAIN_BRANCH, at, Layer::Merged, time).unwrap();
    (view.cut().basis, view.store_value(key).unwrap().map(<[u8]>::to_vec))
}

async fn run_schedule(schedule: Schedule, mode: &str) -> Vec<Event> {
    assert_eq!(schedule.schema_version, SCHEMA_VERSION, "unsupported RTDB DST schedule version");
    let mut recorder = Recorder::new(schedule);
    tokio::time::timeout(TIMEOUT, Box::pin(run(&mut recorder))).await.expect("RTDB DST history stalled");
    recorder.report(mode).unwrap();
    std::mem::take(&mut recorder.events)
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
    for (index, schedule) in schedules.into_iter().enumerate() {
        let observations = run_schedule(schedule, "run").await;
        if index == 0 || index == 3 {
            let replay = run_schedule(schedule, "replay").await;
            assert_eq!(observations, replay, "deterministic trace for seed {}", schedule.seed);
        }
    }
    println!(
        "DST_RESULT {}",
        serde_json::json!({
            "schema_version": SCHEMA_VERSION, "suite": "rtdb-multi", "status": "passed",
            "seed_first": first, "seed_count": count,
        })
    );
}
