//! Scoped-erase jobs at an owner seated on another node (SHARD-v2 §5.1 R56, R4), over the loopback seam of
//! [`remote`](super::remote): a due fired at home for the owner is posted to its seat's scope mail ([`Home::post_scope_job`]); the
//! seat pulls it (`ScopeWork`), runs it on its own writer over its own node's grounds and answers what it did (`ScopeDone`), and the
//! fire at home is given that report. Delivery is idempotent by due.
//!
//! Unrun (no build in this lane). Guessed fixtures, marked GUESS: shard 2 seated on node B over the loopback's own-log port with the
//! in-process registry as its peers (as `remote_staging` has it), a ground that lists one older file, and a unit whose anchor lies
//! at the seat so its registration stays the seat's own.

use std::collections::{BTreeMap, BTreeSet};

use async_trait::async_trait;
use rtdb_fold_persisted::history::{UnitAnchor, registered_place};
use rtdb_value::{cell::Cell, unit_digest::UnitDigest};
use rtdb_writer::due::ScopeJobDue;
use uuid::Uuid;

use super::placed::{defined_over, register_units, unit_anchored_at};
use super::remote_topology::{HOME_DATABASE, Loopback};
use super::*;
use crate::seated::deliver_scope;
use crate::{BackfillGround, FileScan, HomeSide, PurgeReceipts, RetainedScopes, ScopeJobs, SeatScope, SeatScopeJobs, prepare_own};

const SEAT: ShardId = ShardId(2);

/// A ground that lists `files` once each, in order, and reports every shard scanned.
struct Listed(Vec<FileScan>);

#[async_trait]
impl BackfillGround for Listed {
    async fn next(&self, _: &rtdb_fold_persisted::head::HeadState, after: Option<&str>) -> Result<Option<FileScan>> {
        Ok(match after {
            None => self.0.first(),
            Some(after) => self.0.iter().skip_while(|file| file.name != after).nth(1),
        }.cloned())
    }

    async fn publish_sidecar(&self, _: rtdb_fold_persisted::catalog::PublishRecord) -> Result<()> { Ok(()) }

    fn take_sidecars(&self) -> Vec<rtdb_fold_persisted::catalog::PublishRecord> { Vec::new() }

    async fn every_shard_scanned(&self) -> Result<bool> { Ok(true) }
}

/// No erase purged, and no retained version to rewrite.
struct Unpurged;

#[async_trait]
impl PurgeReceipts for Unpurged {
    async fn purged(&self, _: &BTreeSet<u64>) -> Result<BTreeSet<u64>> { Ok(BTreeSet::new()) }
}

#[async_trait]
impl RetainedScopes for Unpurged {
    async fn compact_retained(&self, _: &BTreeMap<[u8; 32], UnitAnchor>) -> Result<()> { Ok(()) }
}

/// The seat's node: it supplies the same grounds for every job, and counts what it was asked for.
struct Node {
    files: Arc<Listed>,
    asked: std::sync::Mutex<Vec<(Uuid, ScopeJobDue)>>,
}

#[async_trait]
impl SeatScopeJobs for Node {
    async fn jobs(&self, issuer: Uuid, due: &ScopeJobDue) -> Result<ScopeJobs> {
        self.asked.lock().unwrap().push((issuer, *due));
        Ok(ScopeJobs { backfill: Arc::clone(&self.files) as Arc<dyn BackfillGround>, receipts: Arc::new(Unpurged), retained: Arc::new(Unpurged) })
    }
}

/// Shard 2, which owns the quarter from `0x80`, seated on node B, home's coordinator and the seat's writer over the seam, units
/// registering, and the seat's node holding one older file whose row carries a unit anchored at the seat.
async fn seated() -> (Loopback, Arc<dyn HomeSide>, ShardWriter, ShardWriter, Arc<Node>, [u8; 32], Cell) {
    let loopback = Loopback::new();
    let home = &loopback.database.home;
    home.place_seated(vec![quarter(0x80)], SEAT, 1, "node-b".to_owned()).await.unwrap();
    prepare_own(home, SEAT, &*loopback.shards(), HOME_DATABASE).await.unwrap();
    let side = loopback.side(home);
    let port = loopback.node_of(2, Arc::clone(&side)).await;
    let (mut coordinator, mut seat) = defined_over(&loopback.database, Some(port as Arc<dyn ShardPort>)).await;
    register_units(&mut coordinator, &mut seat).await;
    let unit = UnitDigest::of(&unit_anchored_at(&seat, SEAT)).0;
    let cell = Cell::At(0x8000_0000u64 << 32 | 1);
    let file = FileScan { name: "f1".to_owned(), attaches: BTreeSet::from([(unit, cell)]), sidecar: None };
    let node = Arc::new(Node { files: Arc::new(Listed(vec![file])), asked: std::sync::Mutex::new(Vec::new()) });
    (loopback, side, coordinator, seat, node, unit, cell)
}

fn scope(node: &Arc<Node>) -> SeatScope { SeatScope { issuer: HOME_DATABASE, jobs: Arc::clone(node) as Arc<dyn SeatScopeJobs> } }

/// SHARD-v2 §5.1 R56, §6 step 2, R4: a switch-over scan owed by an owner seated on another node is posted to its seat, never run
/// at home; the seat pulls it under its epoch, registers the file's pair on its own writer over its own node's grounds, and answers
/// what it did, which the fire at home is given. Posting the same due twice is one job, and nothing is owed once it is answered.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_remote_owner_s_scan_is_pulled_run_on_its_seat_and_reported_to_home() {
    let (loopback, side, _coordinator, mut seat, node, unit, cell) = seated().await;
    let home = Arc::clone(&loopback.database.home);
    let due = ScopeJobDue::backfill(SEAT, seat.head().meta.shard_placement().version(), HOME_DATABASE);

    home.post_scope_job(SEAT, due);
    home.post_scope_job(SEAT, due);
    assert_eq!(side.scope_work(SEAT, 1).await.unwrap(), vec![due], "a due posted twice is one job");
    assert!(home.scope_work(ShardId(1), 1).is_err() && home.scope_work(SEAT, 2).is_err(), "only the seat under its epoch pulls");
    assert!(!seat.head().meta.shard_placement().unit_scopes().is_marked(&unit, registered_place(cell)), "home runs nothing for the seat");
    assert_eq!(home.take_scope_report(SEAT, &due), None, "no report before the seat answers");

    assert_eq!(deliver_scope(&mut seat, &*side, &scope(&node)).await.unwrap(), 1);
    assert_eq!(node.asked.lock().unwrap().as_slice(), &[(HOME_DATABASE, due)], "the seat's own node supplied the grounds");
    seat.catch_up().await.unwrap();
    assert!(seat.head().meta.shard_placement().unit_scopes().is_marked(&unit, registered_place(cell)), "the seat registered the pair");
    assert!(side.scope_work(SEAT, 1).await.unwrap().is_empty(), "the answer settled the job");
    let report = home.scope_reported(SEAT, &due).await.expect("the fire is given the seat's report");
    assert_eq!((report.registered, report.files, report.deferred, report.waiting), (1, 1, 0, false));
    assert_eq!(home.take_scope_report(SEAT, &due), None, "a report is given once");
    assert_eq!(deliver_scope(&mut seat, &*side, &scope(&node)).await.unwrap(), 0, "nothing is owed twice");
}

/// SHARD-v2 §5.1 R56: a lost answer is repeated with the same report, and a job run again after a crash before the answer finds its
/// work done at the owner: it registers nothing a second time.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_job_run_again_after_a_lost_answer_registers_nothing_twice() {
    let (loopback, side, _coordinator, mut seat, node, _unit, _cell) = seated().await;
    let home = Arc::clone(&loopback.database.home);
    let due = ScopeJobDue::backfill(SEAT, seat.head().meta.shard_placement().version(), HOME_DATABASE);
    home.post_scope_job(SEAT, due);

    loopback.plan.drop_next("scope_done", 1);
    assert_eq!(deliver_scope(&mut seat, &*side, &scope(&node)).await.unwrap(), 1, "the reply was lost and the call repeated");
    assert_eq!(loopback.plan.calls("scope_done"), 2);
    assert_eq!(home.take_scope_report(SEAT, &due).map(|report| report.registered), Some(1));

    // The seat crashed before it answered a second post: the job is handed again and its run finds the pair marked.
    home.post_scope_job(SEAT, due);
    assert_eq!(deliver_scope(&mut seat, &*side, &scope(&node)).await.unwrap(), 1);
    let again = home.take_scope_report(SEAT, &due).expect("the repeated run is answered");
    assert_eq!((again.registered, again.files), (0, 1), "a run again over a registered file registers nothing");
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
    let (loopback, side, _coordinator, mut seat, _node, _unit, _cell) = seated().await;
    let home = Arc::clone(&loopback.database.home);
    let due = ScopeJobDue::backfill(SEAT, seat.head().meta.shard_placement().version(), HOME_DATABASE);
    home.post_scope_job(SEAT, due);
    let failing = SeatScope { issuer: HOME_DATABASE, jobs: Arc::new(Failing) };
    assert!(deliver_scope(&mut seat, &*side, &failing).await.is_err());
    assert_eq!(side.scope_work(SEAT, 1).await.unwrap(), vec![due], "the job stays posted for the next pull");
    assert_eq!(home.take_scope_report(SEAT, &due), None, "nothing was answered");
}
