use std::{collections::BTreeMap, process::Command};

use super::*;
use crate::{Assigned, multi::tests::{PausedCheckpointUpload, ip}};
use rtdb_directory::{
    DeploymentRecord, Directory, MemberId, MemberPool, MemberRecord, MemberRole, MemberState, MemoryDirectory, claim, effective_holder,
};
use rtdb_format::journal::{ObjectId, ObjectKind};
use rtdb_store::ObjectStore;
use tokio::sync::oneshot;

const TEST: &str = "multi::tests::dst::checkpoint_handoff::late_checkpoint_and_commit_replay_across_processes";
const CHILD_TRACE: &str = "RTDB_DST_CHECKPOINT_HANDOFF_CHILD_TRACE";

#[tokio::test]
async fn late_checkpoint_and_commit_replay_across_processes() {
    let seed = env_integer("RTDB_DST_SEED").unwrap_or(3);
    if let Some(path) = env::var_os(CHILD_TRACE) {
        let mut recorder = Recorder::new(Schedule::from_seed(seed));
        tokio::time::timeout(TIMEOUT, Box::pin(checkpoint_handoff(&mut recorder)))
            .await.expect("checkpoint handoff stalled");
        recorder.report("checkpoint-handoff").unwrap();
        fs::write(path, recorder.json_lines()).unwrap();
        return;
    }

    let files = tempfile::tempdir().unwrap();
    let traces = ["original", "replay"].map(|name| {
        let path = files.path().join(name);
        let child = Command::new(env::current_exe().unwrap())
            .args([TEST, "--exact", "--nocapture"])
            .env("RTDB_DST_SEED", seed.to_string())
            .env(CHILD_TRACE, &path)
            .output().unwrap();
        assert!(child.status.success(), "{name} on seed {seed}:\n{}\n{}",
            String::from_utf8_lossy(&child.stdout), String::from_utf8_lossy(&child.stderr));
        fs::read_to_string(path).unwrap()
    });
    check_replay(seed, &traces[0], &traces[1]);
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

async fn checkpoint_handoff(recorder: &mut Recorder) {
    let schedule = recorder.schedule.clone();
    let options = testing::Options::new(SIGNED_PRINCIPALS).seed(schedule.seed);
    let mut keepers = testing::Cluster::in_memory(options).await.unwrap();
    let journal = Arc::new(StreamJournal::for_cluster(&keepers, SIGNED_PRINCIPALS[0]).unwrap());
    let observer = StreamJournal::for_cluster(&keepers, SIGNED_PRINCIPALS[2]).unwrap();
    let stream = journal.create(testing::genesis(&keepers, 1)).await.unwrap();
    let cluster = Cluster::new();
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
    let upload = Arc::new(PausedCheckpointUpload { after_put: true, ..PausedCheckpointUpload::new(cluster.store.clone()) });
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
    let manifest_count = cluster.store.list(None).await.unwrap().into_iter().filter(|object| {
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
    assert_eq!(observer.retained_prefix(stream).await.unwrap(), taken);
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
    let trimmed = observer.retained_prefix(stream).await.unwrap();
    assert_eq!(trimmed.floor, next(cut).unwrap());
    assert!(probe_at >= trimmed.floor && probe_at <= trimmed.head);
    let retained = observer.read(stream, trimmed.floor, 128, Duration::ZERO).await.unwrap();
    assert_eq!(retained.records.iter().map(|(position, _)| position.0).collect::<Vec<_>>(),
        (trimmed.floor.0..=trimmed.head.0).collect::<Vec<_>>());
    recorder.record("successor_trim_preserves_suffix", "successor", None, Some(epoch), trimmed.floor);
    let mut reopened = cluster.signed_node(&keepers, stream, 3);
    check_receipt(boot_receipt, &reopened.tx_status(&boot.key).await.unwrap(), true);
    check_receipt(expected, &reopened.tx_status(&suffix.key).await.unwrap(), true);
    check_receipt(probe_receipt, &reopened.tx_status(&probe.key).await.unwrap(), true);
    let layout = schedule.reopened_layout;
    assert_eq!(store_pages(&mut reopened, At::Exactly(probe_receipt.cut.basis), layout).await,
        model.pages(probe_receipt.cut, layout));
    recorder.record("cold_read_matches_model", "reader", None, Some(epoch), probe_at);
    keepers.shutdown().await.unwrap();
}
