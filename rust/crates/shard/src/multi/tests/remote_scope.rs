//! Scoped-erase jobs at an owner seated on another node (SHARD-v2 §5.1 R56, R4), over the loopback seam of
//! [`remote`](super::remote): a due fired at home for the owner is posted to its seat's scope mail ([`Home::post_scope_job`]); the
//! seat pulls it (`ScopeWork`), runs it on its own writer over its own node's grounds and answers what it did (`ScopeDone`), and the
//! fire at home is given that report. Delivery is idempotent by due.
//!
//! Unrun (no build in this lane). Guessed fixtures, marked GUESS: shard 2 seated on node B over the loopback's own-log port with the
//! in-process registry as its peers (as `remote_staging` has it), and a freeze older than X8 standing on an anchor that lies at the
//! seat, which the seat's freeze clear clears.

use std::collections::BTreeSet;

use async_trait::async_trait;
use rtdb_fold_persisted::history::AnchorChange;
use rtdb_value::unit_digest::UnitAnchorKey;
use rtdb_writer::due::ScopeJobDue;
use uuid::Uuid;

use super::placed::{defined_over, register_units, unit_anchored_at};
use super::remote_topology::{HOME_DATABASE, Loopback};
use super::*;
use crate::multi::remote::seated::deliver_scope;
use crate::{HomeSide, PurgeReceipts, ScopeJobs, SeatScope, SeatScopeJobs, prepare_own};

const SEAT: ShardId = ShardId(2);

/// No erase purged.
struct Unpurged;

#[async_trait]
impl PurgeReceipts for Unpurged {
    async fn purged(&self, _: &BTreeSet<u64>) -> Result<BTreeSet<u64>> { Ok(BTreeSet::new()) }
}

/// The seat's node: it supplies the same grounds for every job, and counts what it was asked for.
struct Node {
    asked: std::sync::Mutex<Vec<(Uuid, ScopeJobDue)>>,
}

#[async_trait]
impl SeatScopeJobs for Node {
    async fn jobs(&self, issuer: Uuid, due: &ScopeJobDue) -> Result<ScopeJobs> {
        self.asked.lock().unwrap().push((issuer, *due));
        Ok(ScopeJobs { receipts: Arc::new(Unpurged) })
    }
}

/// Shard 2, which owns the quarter from `0x80`, seated on node B, home's coordinator and the seat's writer over the seam, the
/// database scoped from its `Place`, and a freeze older than X8 standing on the anchor of a unit the seat owns (GUESS: injected into
/// the seat's head, as an owner that folded a dead coordinator's freeze holds it).
async fn seated() -> (Loopback, Arc<dyn HomeSide>, ShardWriter, ShardWriter, Arc<Node>, UnitAnchorKey) {
    let loopback = Loopback::new();
    let home = &loopback.database.home;
    home.place_seated(vec![quarter(0x80)], SEAT, 1, "node-b".to_owned()).await.unwrap();
    prepare_own(home, SEAT, &*loopback.shards(), HOME_DATABASE).await.unwrap();
    let side = loopback.side(home);
    let port = loopback.node_of(2, Arc::clone(&side)).await;
    let (mut coordinator, mut seat) = defined_over(&loopback.database, Some(port as Arc<dyn ShardPort>)).await;
    register_units(&mut coordinator, &mut seat).await;
    let unit = UnitAnchorKey::of(&unit_anchored_at(&seat, SEAT)).unwrap();
    let since = seat.head().cut().system_time.0 - 6_000_000;
    let meta = seat.head().meta.fold_anchor(&unit, &AnchorChange::Erasing { plan: [7; 32], since_micros: since, attempt: rtdb_fold_persisted::history::AnchorAttempt::Unqualified }).unwrap();
    seat.rebase(seat.head().clone().with_meta(Arc::new(meta))).unwrap();
    let node = Arc::new(Node { asked: std::sync::Mutex::new(Vec::new()) });
    (loopback, side, coordinator, seat, node, unit)
}

fn frozen(seat: &ShardWriter, unit: &UnitAnchorKey) -> bool {
    seat.head().meta.shard_placement().unit_scopes().anchor(unit).is_some_and(|anchor| anchor.erasing.is_some())
}

fn scope(node: &Arc<Node>) -> SeatScope { SeatScope { issuer: HOME_DATABASE, jobs: Arc::clone(node) as Arc<dyn SeatScopeJobs> } }

/// SHARD-v2 §5.1 K4, R56, R4: a freeze clear owed by an owner seated on another node is posted to its seat, never run at home; the
/// seat pulls it under its epoch, clears the stale freeze on its own writer over its own node's grounds, and answers what it did,
/// which the fire at home is given. Posting the same due twice is one job, and nothing is owed once it is answered.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_remote_owner_s_freeze_clear_is_pulled_run_on_its_seat_and_reported_to_home() {
    let (loopback, side, _coordinator, mut seat, node, unit) = seated().await;
    let home = Arc::clone(&loopback.database.home);
    let due = ScopeJobDue::freeze_clear(SEAT, seat.head().meta.shard_placement().version(), HOME_DATABASE);

    home.post_scope_job(SEAT, due);
    home.post_scope_job(SEAT, due);
    assert_eq!(side.scope_work(SEAT, 1).await.unwrap(), vec![due], "a due posted twice is one job");
    assert!(home.scope_work(ShardId(1), 1).is_err() && home.scope_work(SEAT, 2).is_err(), "only the seat under its epoch pulls");
    assert!(frozen(&seat, &unit), "home runs nothing for the seat");
    assert_eq!(home.take_scope_report(SEAT, &due), None, "no report before the seat answers");

    assert_eq!(deliver_scope(&mut seat, &*side, &scope(&node), None).await.unwrap(), 1);
    assert_eq!(node.asked.lock().unwrap().as_slice(), &[(HOME_DATABASE, due)], "the seat's own node supplied the grounds");
    seat.catch_up().await.unwrap();
    assert!(!frozen(&seat, &unit), "the seat cleared the stale freeze");
    assert!(side.scope_work(SEAT, 1).await.unwrap().is_empty(), "the answer settled the job");
    let report = home.scope_reported(SEAT, &due).await.expect("the fire is given the seat's report");
    assert_eq!((report.cleared, report.waiting), (1, false));
    assert_eq!(home.take_scope_report(SEAT, &due), None, "a report is given once");
    assert_eq!(deliver_scope(&mut seat, &*side, &scope(&node), None).await.unwrap(), 0, "nothing is owed twice");
}

/// SHARD-v2 §5.1 R56 (GUESS: the job is posted before the task starts, which pulls what home owes on start): a seat's own task
/// runs the scoped-erase jobs home posted it in its loop, beside the staging edits, and reports through `ScopeDone` with no
/// caller driving the delivery.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_running_seat_pulls_runs_and_reports_its_scope_jobs_in_its_own_task() {
    let (loopback, side, _coordinator, seat, node, unit) = seated().await;
    let home = Arc::clone(&loopback.database.home);
    let due = ScopeJobDue::freeze_clear(SEAT, seat.head().meta.shard_placement().version(), HOME_DATABASE);
    home.post_scope_job(SEAT, due);

    let running = crate::RunningShard::spawn_scoped(seat, side, HOME_DATABASE, scope(&node));
    let report = home.scope_reported(SEAT, &due).await.expect("the seat's task answered the job it pulled");
    assert_eq!((report.cleared, report.waiting), (1, false));
    let frozen_after = running.handle().with_writer(move |writer| Box::pin(async move { frozen(writer, &unit) })).await.unwrap();
    assert!(!frozen_after, "the task cleared the stale freeze on its own writer");
    assert_eq!(node.asked.lock().unwrap().as_slice(), &[(HOME_DATABASE, due)]);
}

/// SHARD-v2 §5.1 R56: a lost answer is repeated with the same report, and a job run again after a crash before the answer finds its
/// work done at the owner: it clears nothing a second time.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_job_run_again_after_a_lost_answer_clears_nothing_twice() {
    let (loopback, side, _coordinator, mut seat, node, _unit) = seated().await;
    let home = Arc::clone(&loopback.database.home);
    let due = ScopeJobDue::freeze_clear(SEAT, seat.head().meta.shard_placement().version(), HOME_DATABASE);
    home.post_scope_job(SEAT, due);

    loopback.plan.drop_next("scope_done", 1);
    assert_eq!(deliver_scope(&mut seat, &*side, &scope(&node), None).await.unwrap(), 1, "the reply was lost and the call repeated");
    assert_eq!(loopback.plan.calls("scope_done"), 2);
    assert_eq!(home.take_scope_report(SEAT, &due).map(|report| report.cleared), Some(1));
    seat.catch_up().await.unwrap();

    // The seat crashed before it answered a second post: the job is handed again and its run finds the freeze cleared.
    home.post_scope_job(SEAT, due);
    assert_eq!(deliver_scope(&mut seat, &*side, &scope(&node), None).await.unwrap(), 1);
    let again = home.take_scope_report(SEAT, &due).expect("the repeated run is answered");
    assert_eq!(again.cleared, 0, "a run again over a cleared freeze clears nothing");
}

/// SHARD-v2 §5.1 R56: a job whose grounds the seat's node cannot supply is not answered: it stays posted, and the fire at home is
/// told work is left rather than done.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_job_the_seat_cannot_run_stays_posted_and_the_fire_is_told_work_is_left() {
    struct Failing;
    #[async_trait]
    impl SeatScopeJobs for Failing {
        async fn jobs(&self, _: Uuid, _: &ScopeJobDue) -> Result<ScopeJobs> {
            Err(rtdb_value::error::Anomaly::from_code(super::TEST_LOST, "The node's grounds are not there yet"))
        }
    }
    let (loopback, side, _coordinator, mut seat, _node, _unit) = seated().await;
    let home = Arc::clone(&loopback.database.home);
    let due = ScopeJobDue::freeze_clear(SEAT, seat.head().meta.shard_placement().version(), HOME_DATABASE);
    home.post_scope_job(SEAT, due);
    let failing = SeatScope { issuer: HOME_DATABASE, jobs: Arc::new(Failing) };
    assert!(deliver_scope(&mut seat, &*side, &failing, None).await.is_err());
    assert_eq!(side.scope_work(SEAT, 1).await.unwrap(), vec![due], "the job stays posted for the next pull");
    assert_eq!(home.take_scope_report(SEAT, &due), None, "nothing was answered");
}
