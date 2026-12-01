use std::process::Output;

use super::*;

const VIOLATION: &str = "DST_HOSTED_CELL_VIOLATION ";
const SUFFIX_LAW: &str = "successor_checkpoint_preserves_first_suffix_record";

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum CheckpointCheck {
    #[default]
    Off,
    Verify,
    OverTrim,
}

impl CheckpointCheck {
    pub(super) fn is_off(&self) -> bool { *self == Self::Off }
}

pub(super) fn require(law: &str, holds: bool) {
    if !holds {
        eprintln!("{VIOLATION}{law}");
        panic!("hosted handoff violated {law}");
    }
}

pub(super) fn recorded_law(outcome: &Output) -> Option<&str> {
    if outcome.status.success() { return None; }
    std::str::from_utf8(&outcome.stderr).ok()?.lines().find_map(|line| line.strip_prefix(VIOLATION))
}

pub(super) fn archive(trace: &Path, root: &Path, name: &str) {
    std::fs::create_dir_all(root).unwrap();
    std::fs::copy(trace.with_extension("schedule.json"), root.join(format!("{name}.schedule.json"))).unwrap();
    if trace.exists() { std::fs::copy(trace, root.join(format!("{name}.json"))).unwrap(); }
}

fn simplifications(schedule: &Schedule) -> Vec<Schedule> {
    let mut candidates = Vec::new();
    let reply_losses: [fn(&mut Schedule) -> &mut bool; 3] = [
        |schedule| &mut schedule.lose_directory_reply,
        |schedule| &mut schedule.lose_manifest_reply,
        |schedule| &mut schedule.lose_store_reply,
    ];
    for reply_loss in reply_losses {
        let mut candidate = schedule.clone();
        if std::mem::take(reply_loss(&mut candidate)) && candidate.has_valid_replies() {
            candidates.push(candidate);
        }
    }
    if schedule.checkpoint_check == CheckpointCheck::Verify {
        let mut candidate = schedule.clone();
        candidate.checkpoint_check = CheckpointCheck::Off;
        candidates.push(candidate);
    }
    if schedule.minority_outage {
        let mut candidate = schedule.clone();
        candidate.minority_outage = false;
        candidates.push(candidate);
    }
    if schedule.order != CompletionOrder::ObjectFirst {
        let mut candidate = schedule.clone();
        candidate.order = CompletionOrder::ObjectFirst;
        if candidate.has_valid_replies() { candidates.push(candidate); }
    }
    if schedule.keeper_slot != 0 {
        let mut candidate = schedule.clone();
        candidate.keeper_slot = 0;
        candidates.push(candidate);
    }
    candidates
}

pub(super) async fn reduce(mut schedule: Schedule, law: &str, files: &Path) -> Schedule {
    let mut trial = 0;
    loop {
        let mut shrunk = false;
        for candidate in simplifications(&schedule) {
            let outcome = execute_child(&candidate, &files.join(format!("reduce-{trial}.json"))).await;
            trial += 1;
            if recorded_law(&outcome) == Some(law) {
                schedule = candidate;
                shrunk = true;
                break;
            }
        }
        if !shrunk { return schedule; }
    }
}

impl HostedCell<'_> {
    pub(super) async fn check_successor_checkpoint(
        &self, observer: &StreamJournal, stream: StreamId, check: CheckpointCheck, observations: &mut Observations<'_>,
    ) {
        let owner = &self.successor.availability_zone;
        let capture = self.runtime.broker.arm(Point::CheckpointCapture(owner.clone()));
        let manifest = self.runtime.broker.arm(Point::Manifest(owner.clone()));
        let address = self.successor.control_address.clone().unwrap();
        let control = self.control.clone();
        let mut checkpoint = tokio::spawn(async move {
            control::call(&address, &Request::MaintainApplication { name: DATABASE.into(), parked: None },
                Duration::from_secs(30), &control).await
        });
        let capture = tokio::select! {
            paused = capture.reached() => paused,
            result = &mut checkpoint => panic!("the successor checkpoint bypassed the capture gate: {result:?}"),
        };
        let first_retained = Lsn(capture.payload.as_u64().unwrap() + 1);
        assert!(capture.complete(Decision::Deliver).await);
        observations.record(json!("successor_checkpoint_capture_observed"));
        let manifest = tokio::select! {
            paused = manifest.reached() => paused,
            result = &mut checkpoint => panic!("the successor checkpoint bypassed the manifest gate: {result:?}"),
        };
        observations.record(json!("successor_manifest_persisted_reply_held"));

        let append = store::AppendRequest {
            incarnation: self.incarnation.as_bytes().to_vec(), key: Uuid::from_u128(43).into_bytes().into(),
            writes: vec![store::Write { key: b"\x00\x01p/checkpoint-probe".to_vec(), value: Some(b"after-cut".to_vec()), ..Default::default() }],
            window: Some(store::Window { before: Some(rtdb_directory::now_ms() * 1_000 + 60_000_000), not_before: None }),
            ..Default::default()
        };
        let (mut client, bearer) = store_session(self.flight, self.installation).await;
        let original = append_store(&mut client, &bearer, append.clone()).await.unwrap();
        let Some(store::append_reply::Outcome::Committed(stamp)) = &original.outcome else { panic!("{original:?}") };
        let position = Lsn(stamp.version);
        assert!(position >= first_retained);
        let proof = observer.inclusion(stream, position, position).await.unwrap().verify(observer.anchor()).unwrap();
        let probe = write_item(self.flight, self.installation, 3, "after-cut").await;
        observations.record(json!("store_and_sql_writes_committed_while_successor_manifest_held"));
        assert!(manifest.complete(Decision::Deliver).await);
        let maintained = checkpoint.await.unwrap();
        assert!(matches!(maintained, Ok(Response::ApplicationMaintained { manifest: Some(_) })), "{maintained:?}");
        let mut retained = observer.retained_prefix(stream).await.unwrap();
        let announced = retained.checkpoint.unwrap();
        if check == CheckpointCheck::OverTrim {
            assert_eq!(retained.floor, first_retained);
            assert!(announced > first_retained);
            let epoch = Epoch(observer.verified_writer_epoch(stream).await.unwrap().0 + 1);
            observer.seal(stream, epoch).await.unwrap();
            observer.trim_with_checkpoint(stream, epoch, first_retained, announced).await.unwrap();
            retained = observer.retained_prefix(stream).await.unwrap();
            assert_eq!(retained.floor, Lsn(first_retained.0 + 1));
            assert_eq!(retained.checkpoint, Some(announced));
            observations.record(json!("overtrim_committed_to_signed_quorum"));
        }
        require(SUFFIX_LAW, retained.floor == first_retained && retained.head >= position);
        let after = observer.inclusion(stream, position, position).await.unwrap().verify(observer.anchor()).unwrap();
        assert_eq!(after, proof);
        let (mut client, bearer) = store_session(self.flight, self.installation).await;
        assert_eq!(append_store(&mut client, &bearer, append).await.unwrap().outcome, original.outcome);
        let retry = v1::TxStatusRequest { key: probe.key };
        let observed = flight_receipt(self.flight, self.installation, "rtdb.v1.TxStatus", retry).await;
        assert_eq!((observed.basis, observed.system_time_micros), (probe.basis, probe.system_time_micros));
        let rows = query_labels(self.client, "SELECT label FROM items ORDER BY _id").await;
        assert_eq!(rows, ["checkpoint", "healed", "after-cut"]);
        observations.record(json!({"successor_checkpoint_preserved_rows": rows}));
    }
}

#[test]
fn reducer_simplifications_cover_reply_losses_checkpoint_order_and_keeper_slot() {
    let mut schedule = Schedule::from_seed(42);
    schedule.keeper_slot = 2;
    schedule.order = CompletionOrder::JournalFirst;
    schedule.lose_manifest_reply = false;
    schedule.checkpoint_check = CheckpointCheck::Verify;
    schedule.minority_outage = true;
    let candidates = simplifications(&schedule);
    assert!(candidates.iter().any(|c| !c.lose_directory_reply));
    assert!(candidates.iter().any(|c| !c.lose_store_reply));
    assert!(candidates.iter().any(|c| c.checkpoint_check == CheckpointCheck::Off));
    assert!(candidates.iter().any(|c| !c.minority_outage));
    assert!(candidates.iter().any(|c| c.order == CompletionOrder::ObjectFirst));
    assert!(candidates.iter().any(|c| c.keeper_slot == 0));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hosted_checkpoint_oracle_detects_and_reduces_committed_overtrim() {
    let mut original = Schedule::from_seed(42);
    assert!(original.lose_directory_reply && original.lose_manifest_reply && original.lose_store_reply);
    original.keeper_slot = 2;
    original.checkpoint_check = CheckpointCheck::OverTrim;
    let files = tempfile::tempdir().unwrap();
    let original_trace = files.path().join("overtrim.json");
    let negative = execute_child(&original, &original_trace).await;
    assert_eq!(recorded_law(&negative), Some(SUFFIX_LAW), "{}", String::from_utf8_lossy(&negative.stderr));
    let reduced = reduce(original, SUFFIX_LAW, files.path()).await;
    assert!(!reduced.lose_directory_reply && !reduced.lose_manifest_reply && !reduced.lose_store_reply);
    assert_eq!((reduced.keeper_slot, reduced.order), (0, CompletionOrder::ObjectFirst));
    let reduced_trace = files.path().join("overtrim-reduced.json");
    let replayed = execute_child(&reduced, &reduced_trace).await;
    assert_eq!(recorded_law(&replayed), Some(SUFFIX_LAW), "{}", String::from_utf8_lossy(&replayed.stderr));

    let healthy = Schedule { checkpoint_check: CheckpointCheck::Verify, ..reduced };
    let healthy_trace = files.path().join("healthy.json");
    let verified = run_child(&healthy, &healthy_trace).await;
    let replayed = run_child(&healthy, &files.path().join("healthy-replay.json")).await;
    assert_eq!(verified, replayed);
    if let Some(directory) = std::env::var_os("RTDB_DST_ARTIFACTS") {
        let directory = PathBuf::from(directory);
        archive(&original_trace, &directory, "rtdb-hosted-overtrim");
        archive(&reduced_trace, &directory, "rtdb-hosted-overtrim.reduced");
        archive(&healthy_trace, &directory, "rtdb-hosted-checkpoint");
    }
}
