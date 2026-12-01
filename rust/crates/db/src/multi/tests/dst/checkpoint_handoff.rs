use std::{collections::BTreeMap, path::Path, process::{Command, Output}};

use super::*;
use crate::{Assigned, multi::tests::{PausedCheckpointUpload, ip}};
use rtdb_directory::{
    DeploymentRecord, Directory, MemberId, MemberPool, MemberRecord, MemberRole, MemberState, MemoryDirectory, claim, effective_holder,
};
use rtdb_format::journal::{ObjectId, ObjectKind};
use rtdb_store::{LocalStore, ObjectStore};
use tokio::sync::oneshot;

mod guided;

const TEST: &str = "multi::tests::dst::checkpoint_handoff::late_checkpoint_and_commit_replay_across_processes";
const CHILD_TRACE: &str = "RTDB_DST_CHECKPOINT_HANDOFF_CHILD_TRACE";
const CHILD_MUTATION: &str = "RTDB_DST_CHECKPOINT_HANDOFF_CHILD_MUTATION";
const VIOLATION: &str = "DST_CHECKPOINT_HANDOFF_VIOLATION ";

fn require(law: &str, holds: bool) {
    if !holds {
        eprintln!("{VIOLATION}{law}");
        panic!("checkpoint handoff violated {law}");
    }
}

fn recorded_law(output: &Output) -> Option<String> {
    if output.status.success() { return None; }
    String::from_utf8_lossy(&output.stderr).lines()
        .find_map(|line| line.strip_prefix(VIOLATION).map(str::to_owned))
}

#[derive(Clone, Copy)]
enum MutationControl { None, OverTrim }

fn run_child(schedule: &Schedule, trace: &Path, archive: bool, mutation: MutationControl) -> Output {
    let input = trace.with_extension("schedule.json");
    fs::write(&input, serde_json::to_vec_pretty(schedule).unwrap()).unwrap();
    let mut child = Command::new(env::current_exe().unwrap());
    child.args([TEST, "--exact", "--nocapture"])
        .env("RTDB_DST_SCHEDULE", input)
        .env(CHILD_TRACE, trace);
    match mutation {
        MutationControl::None => child.env_remove(CHILD_MUTATION),
        MutationControl::OverTrim => child.env(CHILD_MUTATION, "over-trim"),
    };
    if !archive { child.env_remove("RTDB_DST_ARTIFACTS"); }
    child.output().unwrap()
}

fn reduce_mutations(mut schedule: Schedule, law: &str, mut replay: impl FnMut(&Schedule) -> Option<String>) -> Schedule {
    let workloads: [fn(&mut Workload) -> &mut Vec<Mutation>; 3] = [
        |work| &mut work.boot,
        |work| &mut work.chosen,
        |work| &mut work.probe,
    ];
    let mut remaining = 32;
    let mut changed = true;
    while changed {
        changed = false;
        for workload in workloads {
            for index in (0..workload(&mut schedule.workload).len()).rev() {
                if workload(&mut schedule.workload).len() == 1 { break; }
                if remaining == 0 { return schedule; }
                remaining -= 1;
                let mut candidate = schedule.clone();
                workload(&mut candidate.workload).remove(index);
                if replay(&candidate).as_deref() == Some(law) {
                    schedule = candidate;
                    changed = true;
                }
            }
        }
    }
    schedule
}

#[tokio::test]
async fn late_checkpoint_and_commit_replay_across_processes() {
    let schedule = match env::var_os("RTDB_DST_SCHEDULE") {
        Some(path) => serde_json::from_slice::<Schedule>(&fs::read(path).unwrap()).unwrap(),
        None => Schedule::from_seed(env_integer("RTDB_DST_SEED").unwrap_or(3)),
    };
    assert_eq!(schedule.schema_version, SCHEDULE_VERSION);
    assert!(schedule.keeper_slot < 3 && (200..=900).contains(&schedule.takeover_tick));
    assert!([&schedule.workload.boot, &schedule.workload.chosen, &schedule.workload.probe]
        .into_iter().all(|workload| (1..=16).contains(&workload.len())));
    let seed = schedule.seed;
    if let Some(path) = env::var_os(CHILD_TRACE) {
        let mut recorder = Recorder::new(schedule);
        let mutation = match env::var(CHILD_MUTATION).as_deref() {
            Ok("over-trim") => MutationControl::OverTrim,
            Err(env::VarError::NotPresent) => MutationControl::None,
            _ => panic!("unknown checkpoint handoff mutation"),
        };
        tokio::time::timeout(TIMEOUT, Box::pin(checkpoint_handoff(&mut recorder, mutation)))
            .await.expect("checkpoint handoff stalled");
        recorder.report("checkpoint-handoff").unwrap();
        fs::write(path, recorder.json_lines()).unwrap();
        return;
    }

    let files = tempfile::tempdir().unwrap();
    let traces = ["original", "replay"].map(|name| {
        let path = files.path().join(name);
        let child = run_child(&schedule, &path, true, MutationControl::None);
        if matches!(env::var("RTDB_DST_REDUCE").as_deref(), Ok("1"))
            && let Some(law) = recorded_law(&child)
            && let Some(artifacts) = env::var_os("RTDB_DST_ARTIFACTS")
        {
            let trace = files.path().join("reduction");
            let reduced = reduce_mutations(schedule.clone(), &law, |candidate| recorded_law(&run_child(candidate, &trace, false, MutationControl::None)));
            let artifacts = PathBuf::from(artifacts);
            fs::create_dir_all(&artifacts).unwrap();
            fs::write(artifacts.join(format!("rtdb-checkpoint-handoff-{seed}.reduced.schedule.json")),
                serde_json::to_vec_pretty(&reduced).unwrap()).unwrap();
        }
        assert!(child.status.success(), "{name} on seed {seed}:\n{}\n{}",
            String::from_utf8_lossy(&child.stdout), String::from_utf8_lossy(&child.stderr));
        fs::read_to_string(path).unwrap()
    });
    check_replay(seed, &traces[0], &traces[1]);
    if let Some(expected) = env::var_os("RTDB_DST_EXPECT_TRACE") {
        check_replay(seed, &fs::read_to_string(expected).unwrap(), &traces[0]);
    }
}

#[test]
fn checkpoint_handoff_reducer_keeps_the_same_law() {
    let mut schedule = Schedule::from_seed(19);
    let necessary = schedule.workload.chosen.pop().unwrap();
    schedule.workload.chosen.insert(0, necessary.clone());
    let reduced = reduce_mutations(schedule.clone(), "suffix_read", |candidate| {
        let law = if candidate.workload.chosen.contains(&necessary) { "suffix_read" } else { "other_failure" };
        Some(law.to_owned())
    });
    assert_eq!(reduced.workload.chosen, [necessary]);
    assert_eq!(reduced.workload.boot.len(), 1);
    assert_eq!(reduced.workload.probe.len(), 1);
    assert_eq!(reduced.keeper_slot, schedule.keeper_slot);
    assert_eq!(reduced.seed, schedule.seed);
}

#[test]
fn checkpoint_handoff_detects_and_reduces_a_committed_overtrim() {
    let schedule = Schedule::from_seed(3);
    let files = tempfile::tempdir().unwrap();
    let trace = files.path().join("over-trim");
    let run = |candidate: &Schedule| run_child(candidate, &trace, false, MutationControl::OverTrim);
    let expected = "trim_matches_checkpoint_cut";
    let first = run(&schedule);
    assert_eq!(recorded_law(&first).as_deref(), Some(expected), "{}", String::from_utf8_lossy(&first.stderr));
    let reduced = reduce_mutations(schedule, expected, |candidate| recorded_law(&run(candidate)));
    assert_eq!(reduced.workload.boot.len(), 1);
    assert_eq!(reduced.workload.chosen.len(), 1);
    assert_eq!(recorded_law(&run(&reduced)).as_deref(), Some(expected));
}

async fn register_holder(directory: &dyn Directory, number: u8, until: i64) -> MemberRecord {
    directory.register_member(MemberRecord {
        id: MemberId(format!("holder-{number}")),
        assigned_writer: None,
        role: MemberRole::Node,
        address: ip(number).to_string(),
        control_address: None,
        availability_zone: "simulated".into(),
        engine_version: "test".into(),
        lease_expires_at_ms: until,
        state: MemberState::Eligible,
        drain_target_engine: None,
        pool: MemberPool::General,
        storage_namespaces: None,
        version: 0,
    }).await.unwrap()
}

fn assigned(record: &DeploymentRecord, members: &BTreeMap<MemberId, MemberRecord>, tick: u64) -> Assigned {
    let preferred = effective_holder(record, members, tick as i64)
        .map(|id| members[id].address.parse().unwrap());
    Assigned { preferred, known: true }
}

#[derive(Clone, Copy)]
enum Completion { Directory, Journal, Objects }

async fn checkpoint_handoff(recorder: &mut Recorder, mutation: MutationControl) {
    let schedule = recorder.schedule.clone();
    let options = testing::Options::new(SIGNED_PRINCIPALS).seed(schedule.seed);
    let mut keepers = testing::Cluster::in_memory(options).await.unwrap();
    let journal = Arc::new(StreamJournal::for_cluster(&keepers, SIGNED_PRINCIPALS[0]).unwrap());
    let observer = StreamJournal::for_cluster(&keepers, SIGNED_PRINCIPALS[2]).unwrap();
    let stream = journal.create(testing::genesis(&keepers, 1)).await.unwrap();
    let cluster = Cluster::new();
    let files = tempfile::tempdir().unwrap();
    let objects = files.path().join("objects");
    let store = Arc::new(LocalStore::open(&objects).unwrap());
    let directory = MemoryDirectory::new();
    let source_member = register_holder(directory.as_ref(), 1, 120).await;
    let destination_member = register_holder(directory.as_ref(), 2, 1_000).await;
    let source_id = source_member.id.clone();
    let destination_id = destination_member.id.clone();
    let members = BTreeMap::from([(source_id.clone(), source_member), (destination_id.clone(), destination_member)]);
    let deployment = directory.create_deployment(DeploymentRecord::new("shop", "acme", 0)).await.unwrap();
    let initial_placement = claim(&deployment, &source_id, &members, recorder.tick as i64).unwrap();
    let placed = directory.replace_deployment(initial_placement, deployment.version).await.applied().unwrap();
    let mut source = cluster.node_on(DATABASE, stream, 1, journal.clone()).with_history_journal(journal.clone());
    let replies = Arc::new(FaultJournal::new(journal));
    source.stream.set_test_journal(replies.clone());
    let upload = Arc::new(PausedCheckpointUpload { after_put: true, ..PausedCheckpointUpload::new(store.clone()) });
    source.store = upload.clone();
    source.create().await.unwrap();
    let assignment = assigned(&placed, &members, recorder.tick);
    let Role::Writer(old_epoch) = source.tick(&assignment).await.unwrap() else { panic!("initial holder is unavailable") };

    let mut model = Model::default();
    recorder.tick = 20;
    cluster.at(recorder.tick as i64);
    let boot = transaction(1, &schedule.workload.boot);
    let boot_receipt = expected_receipt(&observer, stream, 1, recorder.tick).await;
    check_receipt(boot_receipt, &source.transact(&boot).await.unwrap(), false);
    model.commit(boot_receipt, &schedule.workload.boot);
    let capture = source.capture_checkpoint(1).await.unwrap().unwrap();
    let cut = capture.through();
    let builder = source.checkpoint_builder();
    let mut checkpoint = Box::pin(builder.build(capture));
    tokio::select! {
        prepared = &mut checkpoint => panic!("checkpoint bypassed its object reply gate: {}", prepared.is_ok()),
        _ = upload.started.notified() => {}
    }
    let manifest_count = store.list(None).await.unwrap().into_iter().filter(|object| {
        object.key.to_string().parse::<ObjectId>().is_ok_and(|id| id.kind == ObjectKind::Manifest)
    }).count();
    assert_eq!(manifest_count, 1);
    let held_object = recorder.record("manifest_stored_reply_held", "objects", Some(("checkpoint", None)), Some(old_epoch), cut);

    recorder.tick = 40;
    cluster.at(recorder.tick as i64);
    let suffix = transaction(2, &schedule.workload.chosen);
    let expected = expected_receipt(&observer, stream, 2, recorder.tick).await;
    let at = Lsn(expected.cut.basis.position());
    let gate = replies.gate_append_reply(stream, old_epoch, at);
    let mut append = Box::pin(source.transact(&suffix));
    let paused = tokio::select! {
        result = &mut append => panic!("append bypassed its journal reply gate: {result:?}"),
        paused = gate.reached() => paused.unwrap(),
    };
    assert_eq!(paused.result(), &Ok(at));
    let (leaf, _) = chosen_record(&observer, stream, at).await;
    model.commit(expected, &schedule.workload.chosen);
    assert_eq!(leaf.writer_epoch, old_epoch);
    let held_append = recorder.record("commit_chosen_reply_held", "journal", Some(("suffix", None)), Some(old_epoch), at);
    assert_eq!(observer.retained_prefix(stream).await.unwrap().floor, Lsn(1));

    let unavailable = keepers.keepers()[schedule.keeper_slot];
    keepers.stop(unavailable).await.unwrap();
    isolate(&keepers, SIGNED_PRINCIPALS[0]);
    recorder.record("holder_and_keeper_unavailable", "journal", None, Some(old_epoch), at);
    assert!(claim(&placed, &destination_id, &members, recorder.tick as i64).is_none());
    recorder.tick = schedule.takeover_tick;
    cluster.at(recorder.tick as i64);
    let replacement = claim(&placed, &destination_id, &members, recorder.tick as i64).unwrap();
    let (applied, reached) = oneshot::channel();
    let (release_claim, release) = oneshot::channel();
    let mut placement = Box::pin(async {
        let result = directory.replace_deployment(replacement, placed.version).await.applied().unwrap();
        applied.send(()).unwrap();
        release.await.unwrap();
        result
    });
    tokio::select! {
        _ = &mut placement => panic!("placement bypassed its directory reply gate"),
        result = reached => result.unwrap(),
    }
    let moved = directory.deployment(&placed.id).await.unwrap().unwrap();
    assert_eq!(moved.epoch, placed.epoch + 1);
    assert_eq!(moved.holder.as_ref(), Some(&destination_id));
    let held_claim = recorder.record("placement_applied_reply_held", "directory", Some(("claim", None)), None, at);
    let assignment = assigned(&moved, &members, recorder.tick);
    let mut successor = cluster.signed_node(&keepers, stream, 2);
    successor.store = Arc::new(LocalStore::open(&objects).unwrap());
    let Role::Writer(epoch) = successor.tick(&assignment).await.unwrap() else { panic!("successor is unavailable") };
    assert!(epoch > old_epoch);
    let taken = observer.retained_prefix(stream).await.unwrap();
    recorder.record("successor_sealed", "successor", None, Some(epoch), taken.head);
    assert_eq!(taken.floor, Lsn(1));
    check_receipt(boot_receipt, &successor.tx_status(&boot.key).await.unwrap(), true);
    check_receipt(expected, &successor.tx_status(&suffix.key).await.unwrap(), true);

    keepers.restart(unavailable).await.unwrap();
    keepers.heal();
    let mut append = Some(append);
    let mut paused = Some(paused);
    let mut checkpoint = Some(checkpoint);
    let mut prepared = None;
    let mut placement = Some(placement);
    let mut release_claim = Some(release_claim);
    let mut order = [Completion::Directory, Completion::Journal, Completion::Objects];
    if schedule.store_hold_released_first { order.swap(1, 2); }
    order.rotate_right((schedule.seed % 3) as usize);
    for completion in order {
        match completion {
            Completion::Directory => {
                release_claim.take().unwrap().send(()).unwrap();
                assert_eq!(placement.take().unwrap().await, moved);
                recorder.record("placement_reply_delivered", "directory", Some(("claim", Some(held_claim))), None, at);
            }
            Completion::Journal => {
                assert!(paused.take().unwrap().drop_reply());
                assert!(append.take().unwrap().await.is_err());
                recorder.record("commit_reply_lost", "journal", Some(("suffix", Some(held_append))), Some(old_epoch), at);
            }
            Completion::Objects => {
                upload.resume.notify_one();
                prepared = Some(checkpoint.take().unwrap().await.unwrap());
                recorder.record("manifest_reply_delivered", "objects", Some(("checkpoint", Some(held_object))), Some(old_epoch), cut);
            }
        }
    }
    drop(append);
    let prepared = prepared.unwrap();
    match source.announce_checkpoint(prepared).await {
        Ok(Announcement::Invalidated) => {},
        Err(error) if matches!(error.code.as_str(), "rtdb/no-writer" | "rtdb/writer-fenced") => {},
        outcome => panic!("old holder modified the checkpoint after takeover: {outcome:?}"),
    }
    require("stale_checkpoint_does_not_change_prefix", observer.retained_prefix(stream).await.unwrap() == taken);
    recorder.record("stale_checkpoint_refused", "holder", None, Some(epoch), taken.head);

    let capture = successor.capture_checkpoint(1).await.unwrap().unwrap();
    let cut = capture.through();
    let prepared = successor.checkpoint_builder().build(capture).await.unwrap();
    recorder.tick += 10;
    cluster.at(recorder.tick as i64);
    let probe = transaction(3, &schedule.workload.probe);
    let probe_receipt = expected_receipt(&observer, stream, 3, recorder.tick).await;
    check_receipt(probe_receipt, &successor.transact(&probe).await.unwrap(), false);
    model.commit(probe_receipt, &schedule.workload.probe);
    let probe_at = Lsn(probe_receipt.cut.basis.position());
    assert!(matches!(successor.announce_checkpoint(prepared).await.unwrap(), Announcement::Announced(_)));
    let mut trimmed = observer.retained_prefix(stream).await.unwrap();
    if let MutationControl::OverTrim = mutation {
        assert_eq!(trimmed.floor, probe_at);
        let writer = successor.stream.history.as_ref().unwrap();
        writer.trim_with_checkpoint(stream, epoch, probe_at, trimmed.checkpoint.unwrap()).await.unwrap();
        trimmed = observer.retained_prefix(stream).await.unwrap();
        assert_eq!(trimmed.floor, next(probe_at).unwrap());
    }
    require("trim_matches_checkpoint_cut", trimmed.floor == next(cut).unwrap());
    require("trim_preserves_successor_write", probe_at >= trimmed.floor && probe_at <= trimmed.head);
    let retained = observer.read(stream, trimmed.floor, 128, Duration::ZERO).await.unwrap();
    require("retained_suffix_contiguous", retained.records.iter().map(|(position, _)| position.0)
        .eq(trimmed.floor.0..=trimmed.head.0));
    recorder.record("successor_trim_preserves_suffix", "successor", None, Some(epoch), trimmed.floor);
    let mut reopened = cluster.signed_node(&keepers, stream, 3);
    reopened.store = Arc::new(LocalStore::open(&objects).unwrap());
    check_receipt(boot_receipt, &reopened.tx_status(&boot.key).await.unwrap(), true);
    check_receipt(expected, &reopened.tx_status(&suffix.key).await.unwrap(), true);
    check_receipt(probe_receipt, &reopened.tx_status(&probe.key).await.unwrap(), true);
    let layout = schedule.reopened_layout;
    require("cold_read_matches_model", store_pages(&mut reopened, At::Exactly(probe_receipt.cut.basis), layout).await
        == model.pages(probe_receipt.cut, layout));
    recorder.record("cold_read_matches_model", "reader", None, Some(epoch), probe_at);
    keepers.shutdown().await.unwrap();
}
