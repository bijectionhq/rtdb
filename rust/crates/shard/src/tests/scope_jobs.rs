//! A shard's scoped-erase jobs (SHARD-v2 §5.1 §2, §6, K4, R56): the switch-over scan, the stale-freeze clear and the post-purge
//! compaction, and a fork member's derived erase run end to end. The fixtures are guesses and unrun.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
};

use async_trait::async_trait;
use rtdb_fold_core::erasure::FamilyErase;
use rtdb_fold_persisted::history::{AnchorChange, UnitAnchor, anchor_cell};
use rtdb_format::log_record::shard::{ScopeStage, XactOutcome};
use rtdb_tx::{anchors::AnchorCommit, request::FamilyResolution};
use rtdb_value::{cell::Cell, error::Anomaly, unit_digest::UnitDigest};

use super::{
    executor::{cross_frames, family_before_erase, root_erases},
    expiring::{applied, judged, typed},
    placed::{anchored, defined, name_in, put_with, register_units, unit_anchored_at},
    *,
};
use crate::{BackfillGround, FileScan, PurgeReceipts, RetainedScopes, ScopeDues, ScopeJobs};
use rtdb_writer::due::{DuePurpose, DueReporter, DueSet, OwedScope, ReportPosition, ScopeJobDue};

/// Folds `change` into `writer`'s own anchor table, as an owner that had folded the records of it holds it.
fn inject(writer: &mut ShardWriter, unit: &[u8; 32], change: AnchorChange) {
    let meta = writer.head().meta.fold_anchor(unit, &change).unwrap();
    writer.rebase(writer.head().clone().with_meta(Arc::new(meta))).unwrap();
}

fn digest(unit: &[u8]) -> [u8; 32] { UnitDigest::of(unit).0 }

fn anchor_of(writer: &ShardWriter, unit: &[u8; 32]) -> Option<UnitAnchor> {
    writer.head().meta.shard_placement().unit_scopes().anchor(unit).cloned()
}

/// A ground that lists `files`, fails once when asked for the file named `fail_at`, and reports every shard scanned as `scanned`.
struct Files {
    files: Vec<FileScan>,
    fail_at: Mutex<Option<String>>,
    scanned: bool,
    published: Mutex<Vec<String>>,
}

impl Files {
    fn of(files: Vec<FileScan>) -> Self { Self { files, fail_at: Mutex::new(None), scanned: true, published: Mutex::new(Vec::new()) } }
}

#[async_trait]
impl BackfillGround for Files {
    async fn next(&self, _: &rtdb_fold_persisted::head::HeadState, after: Option<&str>) -> Result<Option<FileScan>> {
        let next = match after {
            None => self.files.first(),
            Some(after) => self.files.iter().skip_while(|file| file.name != after).nth(1),
        };
        if let Some(file) = next
            && self.fail_at.lock().unwrap().as_deref() == Some(file.name.as_str())
        {
            self.fail_at.lock().unwrap().take();
            return Err(Anomaly::from_code(super::TEST_LOST, "The scan was interrupted"));
        }
        Ok(next.cloned())
    }

    async fn publish_sidecar(&self, _: rtdb_fold_persisted::catalog::PublishRecord) -> Result<()> { Ok(()) }

    fn take_sidecars(&self) -> Vec<rtdb_fold_persisted::catalog::PublishRecord> { Vec::new() }

    async fn every_shard_scanned(&self) -> Result<bool> { Ok(self.scanned) }
}

fn file(name: &str, attaches: impl IntoIterator<Item = ([u8; 32], Cell)>) -> FileScan {
    FileScan { name: name.to_owned(), attaches: attaches.into_iter().collect(), sidecar: None }
}

/// Purge receipts that landed for exactly `landed`, and the tombstones the retained versions were rewritten to.
#[derive(Default)]
struct Purges {
    landed: BTreeSet<u64>,
    rewritten: Mutex<Vec<BTreeMap<[u8; 32], UnitAnchor>>>,
}

#[async_trait]
impl PurgeReceipts for Purges {
    async fn purged(&self, positions: &BTreeSet<u64>) -> Result<BTreeSet<u64>> {
        Ok(positions.intersection(&self.landed).copied().collect())
    }
}

#[async_trait]
impl RetainedScopes for Purges {
    async fn compact_retained(&self, tombstones: &BTreeMap<[u8; 32], UnitAnchor>) -> Result<()> {
        self.rewritten.lock().unwrap().push(tombstones.clone());
        Ok(())
    }
}

/// A cell of the quarter shard 2 owns, by its place and coordinate.
fn cell_at(place: u32, coordinate: u32) -> Cell { Cell::At(u64::from(place) << 32 | u64::from(coordinate)) }

/// SHARD-v2 §5.1 K4, X8: the owner of an anchor clears a freeze whose coordinator died, once `slot_window_max` passed since
/// it, by the plan it names; a freeze younger than the bound is a live coordinator's and stands, a freeze of another plan stays,
/// and a shard that does not own the anchor selects none.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn k4_a_stale_freeze_is_cleared_by_its_anchor_s_owner_after_x8_and_a_live_one_is_not() {
    let (_database, mut home, mut two) = defined().await;
    register_units(&mut home, &mut two).await;
    let (stale, live) = (digest(&unit_anchored_at(&home, ShardId::HOME)), {
        let placement = home.head().meta.shard_placement().clone();
        let other = (0u32..).map(|number| format!("live-{number}").into_bytes())
            .find(|unit| placement.owner(anchor_cell(&digest(unit))).shard == ShardId::HOME && digest(unit) != digest(&unit_anchored_at(&home, ShardId::HOME)))
            .unwrap();
        digest(&other)
    });
    let now = home.head().cut().system_time.0;
    let (stale_plan, live_plan) = ([7; 32], [8; 32]);
    inject(&mut home, &stale, AnchorChange::Erasing { plan: stale_plan, since_micros: now - 6_000_000 });
    inject(&mut home, &live, AnchorChange::Erasing { plan: live_plan, since_micros: now });

    let (plans, before) = home.stale_freezes();
    assert_eq!(plans, BTreeMap::from([(stale_plan, vec![stale])]), "only the freeze older than X8 is stale");
    assert_eq!(before.0, now - 5_000_000);
    inject(&mut two, &stale, AnchorChange::Erasing { plan: stale_plan, since_micros: now - 6_000_000 });
    assert!(two.stale_freezes().0.is_empty(), "a shard that does not own the anchor clears no freeze of it");

    let wrong = home.commit_anchors(AnchorCommit::Clear { plan: [9; 32], units: vec![stale], before }).await;
    assert!(wrong.is_ok(), "a clear of another plan is decided and changes nothing");
    home.catch_up().await.unwrap();
    assert!(anchor_of(&home, &stale).is_some_and(|anchor| anchor.erasing.is_some()), "another plan's clear leaves the freeze");

    assert_eq!(home.clear_stale_freezes().await.unwrap(), 1);
    home.catch_up().await.unwrap();
    assert_eq!(anchor_of(&home, &stale).unwrap().erasing, None, "the stale freeze is cleared");
    assert_eq!(anchor_of(&home, &stale).unwrap().plans, vec![stale_plan], "the plan history keeps the cleared plan");
    assert!(anchor_of(&home, &live).is_some_and(|anchor| anchor.erasing.is_some_and(|erasing| erasing.plan == live_plan)), "a live freeze stands");
    assert_eq!(home.clear_stale_freezes().await.unwrap(), 0, "nothing stale is left to clear");
}

/// SHARD-v2 §5.1 K4: a clear of a freeze whose erase closed the unit in the meantime changes nothing: only an open, frozen anchor
/// of the named plan clears.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn k4_a_clear_leaves_a_closed_unit_s_anchor_as_it_is() {
    let (_database, mut home, mut two) = defined().await;
    register_units(&mut home, &mut two).await;
    let unit = digest(&unit_anchored_at(&home, ShardId::HOME));
    inject(&mut home, &unit, AnchorChange::Erasing { plan: [7; 32], since_micros: 1 });
    inject(&mut home, &unit, AnchorChange::Close { plan: [7; 32], at: 9 });
    assert!(home.stale_freezes().0.is_empty(), "a closed unit holds no freeze to clear");
    home.commit_anchors(AnchorCommit::Clear { plan: [7; 32], units: vec![unit], before: Timestamp(i64::MAX) }).await.unwrap();
    home.catch_up().await.unwrap();
    assert_eq!(anchor_of(&home, &unit).unwrap().closed, Some(9));
}

/// SHARD-v2 §6 step 2: the scan registers each (unit, place) its files' rows attach at the unit's anchor with the owner's marker,
/// is interrupted, and resumes: what it registered is marked and left out, the rest registers, and a third run registers
/// nothing. A cell another shard owns is left to that shard.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s6_an_interrupted_backfill_resumes_and_registers_each_pair_once() {
    let (_database, mut home, mut two) = defined().await;
    register_units(&mut home, &mut two).await;
    let (at_home, at_two) = (digest(&unit_anchored_at(&two, ShardId::HOME)), digest(&unit_anchored_at(&two, ShardId(2))));
    let (first, second, third) = (cell_at(0x8000_0000, 1), cell_at(0x8100_0000, 2), cell_at(0x8200_0000, 3));
    let elsewhere = cell_at(0x4000_0000, 9);
    let ground = Files::of(vec![
        file("f1", [(at_home, first), (at_home, elsewhere)]),
        file("f2", [(at_two, second)]),
        file("f3", [(at_home, third)]),
    ]);
    *ground.fail_at.lock().unwrap() = Some("f2".to_owned());

    let interrupted = two.backfill_scope(&ground, Some(&super::staged::ground())).await;
    assert!(interrupted.is_err(), "the scan stopped at the second file");
    home.catch_up().await.unwrap();
    two.catch_up().await.unwrap();
    let place = |cell: Cell| rtdb_fold_persisted::history::registered_place(cell);
    assert!(two.head().meta.shard_placement().unit_scopes().is_marked(&at_home, place(first)), "the first file's pair is marked");
    assert!(anchor_of(&home, &at_home).is_some_and(|anchor| anchor.places.contains(&place(first))), "and registered at its anchor");
    assert!(!two.head().meta.shard_placement().unit_scopes().is_marked(&at_two, place(second)), "the second file was not reached");
    assert!(!two.head().meta.shard_placement().unit_scopes().is_marked(&at_home, place(elsewhere)), "another owner's cell is not marked here");

    let resumed = two.backfill_scope(&ground, Some(&super::staged::ground())).await.unwrap();
    assert_eq!((resumed.registered, resumed.files, resumed.deferred), (2, 3, 0), "the pairs not yet marked register, every file is covered");
    assert!(resumed.complete());
    home.catch_up().await.unwrap();
    two.catch_up().await.unwrap();
    for (unit, cell) in [(at_home, first), (at_two, second), (at_home, third)] {
        assert!(two.head().meta.shard_placement().unit_scopes().is_marked(&unit, place(cell)));
    }
    assert!(anchor_of(&two, &at_two).is_some_and(|anchor| anchor.places.contains(&place(second))), "an anchor this shard owns registers locally");
    assert_eq!(two.backfill_scope(&ground, Some(&super::staged::ground())).await.unwrap().registered, 0, "a scan run again over registered files changes nothing");
}

/// SHARD-v2 §5.1 K2, §6: a file whose unit an erase froze is deferred, not failed, and registers once the freeze clears.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s6_a_file_holding_a_frozen_unit_is_deferred_and_registers_after_the_freeze_clears() {
    let (_database, mut home, mut two) = defined().await;
    register_units(&mut home, &mut two).await;
    let unit = digest(&unit_anchored_at(&two, ShardId(2)));
    let ground = Files::of(vec![file("f1", [(unit, cell_at(0x8000_0000, 1))])]);
    inject(&mut two, &unit, AnchorChange::Erasing { plan: [7; 32], since_micros: 1 });
    let deferred = two.backfill_scope(&ground, Some(&super::staged::ground())).await.unwrap();
    assert_eq!((deferred.registered, deferred.deferred), (0, 1));
    assert!(!deferred.complete(), "a scan that deferred a file is not durable");
    inject(&mut two, &unit, AnchorChange::Clear { plan: [7; 32] });
    let done = two.backfill_scope(&ground, Some(&super::staged::ground())).await.unwrap();
    assert_eq!((done.registered, done.deferred), (1, 0));
    assert!(done.complete());
}

/// SHARD-v2 §6 step 3: home appends `Scoped`, the switch-over's `Migrated`, only once its own scan is complete and every shard's is.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s6_home_migrates_once_every_shard_s_scan_is_durable_and_not_before() {
    for (scanned, switched) in [(false, false), (true, true)] {
        let (_database, mut home, mut two) = defined().await;
        register_units(&mut home, &mut two).await;
        let mut ground = Files::of(Vec::new());
        ground.scanned = scanned;
        let purges = Arc::new(Purges::default());
        let jobs = ScopeJobs { backfill: Arc::new(ground), receipts: purges.clone(), retained: purges };
        let report = home.run_scope_job(OwedScope::Backfill, &jobs, Some(&super::staged::ground())).await.unwrap();
        assert_eq!((report.switched, report.waiting), (switched, !switched), "home waits on another owner's scan, which a later fire asks again");
        two.catch_up().await.unwrap();
        assert_eq!(home.head().meta.shard_placement().scopes_erasure(), switched);
        assert_eq!(two.head().meta.shard_placement().scopes_erasure(), switched, "every shard folds the switch");
        if switched {
            assert!(home.migrate_scope().await.unwrap().is_none(), "a scoped database migrates once");
        }
    }
}

/// SHARD-v2 §2: once a closed unit's purge receipt landed, its anchor is compacted in the live row and in every retained version;
/// a unit whose receipt has not landed keeps its row, and the tombstone holds no place id.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s2_compaction_leaves_no_place_ids_once_the_purge_receipt_landed() {
    let (_database, mut home, mut two) = defined().await;
    register_units(&mut home, &mut two).await;
    let (purged, waiting) = (digest(&unit_anchored_at(&home, ShardId::HOME)), {
        let placement = home.head().meta.shard_placement().clone();
        let first = digest(&unit_anchored_at(&home, ShardId::HOME));
        digest(&(0u32..).map(|number| format!("waiting-{number}").into_bytes())
            .find(|unit| placement.owner(anchor_cell(&digest(unit))).shard == ShardId::HOME && digest(unit) != first).unwrap())
    });
    let place = rtdb_value::id::Place::At([0x5a, 0x6b, 0x7c, 0x8d]);
    for (unit, at) in [(purged, 9), (waiting, 12)] {
        inject(&mut home, &unit, AnchorChange::Register { place });
        inject(&mut home, &unit, AnchorChange::Erasing { plan: [7; 32], since_micros: 1 });
        inject(&mut home, &unit, AnchorChange::Close { plan: [7; 32], at });
    }
    let receipts = Purges { landed: BTreeSet::from([9]), ..Purges::default() };
    assert_eq!(home.compact_purged(&receipts, &receipts).await.unwrap(), 1, "only the unit whose receipt landed compacts");
    home.catch_up().await.unwrap();
    let tombstone = anchor_of(&home, &purged).unwrap();
    assert!(tombstone.compacted && tombstone.places.is_empty() && tombstone.children.is_empty() && tombstone.parent.is_none(),
        "the live row holds no place id: {tombstone:?}");
    assert_eq!((tombstone.closed, tombstone.plans.clone()), (Some(9), vec![[7; 32]]));
    assert!(!anchor_of(&home, &waiting).unwrap().compacted && anchor_of(&home, &waiting).unwrap().places.contains(&place));
    let rewritten = receipts.rewritten.lock().unwrap();
    assert_eq!(rewritten.len(), 1, "the retained versions were rewritten once");
    assert_eq!(rewritten[0].keys().copied().collect::<Vec<_>>(), vec![purged]);
    assert!(rewritten[0].values().all(|row| row.places.is_empty() && row.compacted), "the rewrite names no place id");
    drop(rewritten);
    assert_eq!(home.compact_purged(&receipts, &receipts).await.unwrap(), 0, "a compacted anchor is compacted once");
    assert_eq!(receipts.rewritten.lock().unwrap().len(), 2, "a retained rewrite that failed once is asked again");
}

/// SHARD-v2 §5.1 K12 (R56; unrun, the fixture's family root is the ledger fixture's): a fork member resolves a family erase by a
/// derived scoped `Xact` of its own, which gates no grant and closes the unit at the member's anchor and at the owner of the
/// place its row lies in; once the member's purge receipt landed, the member compacts the anchor of its inherited reference.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn k12_a_fork_member_derives_the_family_erase_and_compacts_its_anchor_after_its_purge() {
    let (database, mut home, mut two) = defined().await;
    register_units(&mut home, &mut two).await;
    home.switch_scope(ScopeStage::Scoped).await.unwrap();
    two.catch_up().await.unwrap();
    let (own, root) = (uuid::Uuid::from_u128(0xd0), uuid::Uuid::from_u128(0xd1));
    let (family, marks) = family_before_erase(&database, own, root).await;
    home.with_family(Arc::clone(&family));
    two.with_family(Arc::clone(&family));

    let far = name_in(two.head().snapshot().lineage_keys(), 0x80);
    let unit = unit_anchored_at(&two, ShardId::HOME);
    let unit_digest = digest(&unit);
    let write = anchored(&two, typed(&two, 2, Vec::new(), vec![put_with(&far, b"r1", &[&unit], None)]));
    assert!(applied(&judged(&mut two, write).await), "the member's row of the unit lands and registers its place");
    home.catch_up().await.unwrap();
    two.catch_up().await.unwrap();
    let registered = anchor_of(&home, &unit_digest).unwrap().places;
    assert!(!registered.is_empty());

    root_erases(&database, &marks, root, &[&unit]).await;
    let erase = FamilyErase { issuer: *root.as_bytes(), position: 4, units: BTreeSet::from([unit_digest]) };
    home.derive_erase(&FamilyResolution { erase }).await.unwrap();
    assert!(database.home.uncommitted_globals().is_empty(), "the derived erase gates no grant");
    assert!(cross_frames(&database).iter().any(|(_, _, record)| matches!(record,
        ShardRecord::Xact { outcome: XactOutcome::Commit, scoped: Some(scope), .. }
            if scope.units == vec![unit_digest] && scope.resolves == Some((*root.as_bytes(), 4)))), "the member's own Xact names the erase it resolves");
    home.catch_up().await.unwrap();
    two.catch_up().await.unwrap();
    let closed = anchor_of(&home, &unit_digest).unwrap();
    assert!(closed.closed.is_some() && closed.erasing.is_none(), "the anchor closed under the derived erase");
    assert!(two.head().meta.shard_placement().is_unit_erased(&unit_digest), "the owner of the family's place folded the closure");

    let receipts = Purges { landed: BTreeSet::from([closed.closed.unwrap()]), ..Purges::default() };
    assert_eq!(home.compact_purged(&receipts, &receipts).await.unwrap(), 1);
    home.catch_up().await.unwrap();
    let tombstone = anchor_of(&home, &unit_digest).unwrap();
    assert!(tombstone.compacted && tombstone.places.is_empty(), "the member's anchor holds no place id after its purge: {tombstone:?}");
    assert_eq!(receipts.rewritten.lock().unwrap()[0].get(&unit_digest), Some(&tombstone), "the inherited reference is rewritten to the tombstone");
}

/// A due reporter that records what is armed, in order, as the pool's would arm it.
#[derive(Default)]
struct Armed(Mutex<Vec<(uuid::Uuid, ScopeJobDue, i64)>>);

impl Armed {
    fn jobs(&self) -> Vec<(uuid::Uuid, ScopeJobDue, i64)> { self.0.lock().unwrap().clone() }
}

impl DueReporter for Armed {
    fn report<'a>(
        &'a self, database: uuid::Uuid, _: ReportPosition, set: &'a DueSet,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + Send + 'a>> {
        Box::pin(async move {
            for purpose in &set.entries {
                if let DuePurpose::ScopeJob { due, at_micros } = purpose {
                    self.0.lock().unwrap().push((database, *due, *at_micros));
                }
            }
            Ok(())
        })
    }
}

fn jobs_over(ground: Files, purges: Arc<Purges>) -> ScopeJobs { ScopeJobs { backfill: Arc::new(ground), receipts: purges.clone(), retained: purges } }

/// SHARD-v2 §5.1 §6 step 2, R56 (unrun): the move to `Registering` arms the scan of every owner as a due of the issuer targeted at
/// it, at the database its stream lives in and the placement version, before the stage is appended; the move to `Scoped` arms none,
/// and a writer with no reporter arms none.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s6_the_switch_to_registering_arms_each_owner_s_scan_as_a_due_and_the_scoped_switch_arms_none() {
    let (_database, home, mut two) = defined().await;
    let (armed, issuer) = (Arc::new(Armed::default()), uuid::Uuid::from_u128(0xd0));
    let mut home = home.with_scope_dues(Some(ScopeDues::new(armed.clone(), issuer)));
    home.switch_scope(ScopeStage::Registering).await.unwrap();
    two.catch_up().await.unwrap();
    let placement = home.head().meta.shard_placement().clone();
    let expected: BTreeSet<(OwedScope, Option<ShardId>, uuid::Uuid, u64, i64)> = [ShardId::HOME, ShardId(2)].into_iter()
        .map(|owner| (OwedScope::Backfill, Some(owner), placement.stream_of(owner).map_or(issuer, |stream| stream.database()), placement.version(), 0))
        .collect();
    let jobs = armed.jobs();
    assert!(jobs.iter().all(|(under, ..)| *under == issuer), "armed as dues of the issuer");
    assert_eq!(jobs.iter().map(|(_, due, at)| (due.job, due.shard(), due.database, due.placed, *at)).collect::<BTreeSet<_>>(), expected);
    home.switch_scope(ScopeStage::Scoped).await.unwrap();
    assert_eq!(armed.jobs().len(), jobs.len(), "the move to Scoped arms no scan");

    let (_database, mut bare, _two) = defined().await;
    bare.switch_scope(ScopeStage::Registering).await.unwrap();
    assert!(bare.head().meta.shard_placement().registers_units(), "a writer with no reporter switches and arms nothing");
}

/// SHARD-v2 §5.1 K4, X8, R56 (unrun): a coordinator arms the clear of a freeze at the owner of each anchor it is about to freeze, for
/// the instant the bound passes on the keeper-witnessed clock of its own head: the owner's due, not a lane's clock, clears it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn k4_a_coordinator_arms_the_freeze_clear_at_each_anchor_s_owner_for_the_instant_x8_passes() {
    let (_database, mut home, mut two) = defined().await;
    register_units(&mut home, &mut two).await;
    let (armed, issuer) = (Arc::new(Armed::default()), uuid::Uuid::from_u128(0xd0));
    let mut two = two.with_scope_dues(Some(ScopeDues::new(armed.clone(), issuer)));
    let (at_home, at_two) = (digest(&unit_anchored_at(&two, ShardId::HOME)), digest(&unit_anchored_at(&two, ShardId(2))));
    two.arm_freeze_clears(&[at_home, at_two, at_home]).await.unwrap();
    let bound = two.head().cut().system_time.0 + i64::try_from(crate::FREEZE_CLEAR_AFTER.as_micros()).unwrap();
    let jobs = armed.jobs();
    assert_eq!(jobs.iter().map(|(_, due, at)| (due.job, due.shard(), *at)).collect::<BTreeSet<_>>(), BTreeSet::from([
        (OwedScope::FreezeClear, Some(ShardId::HOME), bound), (OwedScope::FreezeClear, Some(ShardId(2)), bound),
    ]), "one clear per owner, however many anchors it holds, at the bound on the head's witnessed time");
}

/// SHARD-v2 §5.1 R56 (unrun): a job the due runner fires runs what it owes and answers whether work is left: a freeze clear clears the
/// stale freeze and waits on the live one; a compaction compacts what its receipts allow; a database that registers no unit owes
/// no clear and no compaction, and its scan waits for the switch.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r56_a_fired_job_runs_what_it_owes_and_answers_whether_work_is_left() {
    let (_database, mut home, two) = defined().await;
    let jobs = jobs_over(Files::of(Vec::new()), Arc::new(Purges::default()));
    let mut two = two;
    assert!(!two.head().meta.shard_placement().registers_units());
    assert_eq!(two.run_scope_job(OwedScope::FreezeClear, &jobs, Some(&super::staged::ground())).await.unwrap(), crate::JobsReport::default(), "nothing owed before the switch");
    assert_eq!(two.run_scope_job(OwedScope::Compaction, &jobs, Some(&super::staged::ground())).await.unwrap(), crate::JobsReport::default());
    assert!(two.run_scope_job(OwedScope::Backfill, &jobs, Some(&super::staged::ground())).await.unwrap().waiting, "a scan fired ahead of the stage waits for it");

    register_units(&mut home, &mut two).await;
    let (stale, live) = (digest(&unit_anchored_at(&home, ShardId::HOME)), {
        let placement = home.head().meta.shard_placement().clone();
        let first = digest(&unit_anchored_at(&home, ShardId::HOME));
        digest(&(0u32..).map(|number| format!("young-{number}").into_bytes())
            .find(|unit| placement.owner(anchor_cell(&digest(unit))).shard == ShardId::HOME && digest(unit) != first).unwrap())
    });
    let now = home.head().cut().system_time.0;
    inject(&mut home, &stale, AnchorChange::Erasing { plan: [7; 32], since_micros: now - 6_000_000 });
    inject(&mut home, &live, AnchorChange::Erasing { plan: [8; 32], since_micros: now });
    let first = home.run_scope_job(OwedScope::FreezeClear, &jobs, Some(&super::staged::ground())).await.unwrap();
    assert_eq!((first.cleared, first.waiting), (1, true), "the stale freeze clears and the live one waits for a later fire");
    assert_eq!(first.until, Some(Timestamp(now + 5_000_000)), "which comes due when the live freeze passes the bound");
    home.catch_up().await.unwrap();
    assert_eq!(anchor_of(&home, &stale).unwrap().erasing, None);
    inject(&mut home, &live, AnchorChange::Clear { plan: [8; 32] });
    let second = home.run_scope_job(OwedScope::FreezeClear, &jobs, Some(&super::staged::ground())).await.unwrap();
    assert_eq!((second.cleared, second.waiting, second.until), (0, false, None), "nothing is left for a later fire");
}

/// SHARD-v2 §5.1 §6 step 2 (R56): a protected part staged before the database registered units is covered by the scan through
/// the owner's staging root: its unit registers at its anchor with the owner's marker at the part's row cell, the part counts
/// as covered, and a second pass registers nothing. Guessed fixture: one in-memory page store as the staging ground.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s6_a_part_staged_before_the_switch_registers_its_unit_through_the_scan() {
    use rtdb_tx::publication::{Part, PartCell, PartKey};
    let (_database, mut home, mut two) = defined().await;
    let (ground, id) = (super::staged::ground(), super::staged::publication(&two));
    let keys = two.head().snapshot().lineage_keys().clone();
    let place = name_in(&keys, 0x80);
    let unit = unit_anchored_at(&two, ShardId::HOME);
    let cell = super::staged::cell_of(&two, &place, b"row");
    let part = Part::new(Vec::new(), vec![put_with(&place, b"row", &[&unit], None)], None).unwrap();
    let root = two.head().meta.staging_root().clone();
    let (_, edit) = ground.directory()
        .stage(&root, &id, PartKey { cell: PartCell::at(cell), name: vec![1] }, None, part, ground.limit, None).await.unwrap();
    ground.pages.finish().await.unwrap();
    two.commit_staging_edit(edit.expect("a new part edits the root")).await.unwrap();
    register_units(&mut home, &mut two).await;
    let place_of = rtdb_fold_persisted::history::registered_place(cell);
    assert!(!two.head().meta.shard_placement().unit_scopes().is_marked(&digest(&unit), place_of), "a part staged before the switch attached nothing");

    let files = Files::of(Vec::new());
    let scanned = two.backfill_scope(&files, Some(&ground)).await.unwrap();
    assert_eq!((scanned.registered, scanned.parts, scanned.deferred), (1, 1, 0), "the staged part's unit registers and the part is covered");
    assert!(scanned.complete());
    home.catch_up().await.unwrap();
    two.catch_up().await.unwrap();
    assert!(two.head().meta.shard_placement().unit_scopes().is_marked(&digest(&unit), place_of), "the owner takes the marker");
    assert!(anchor_of(&home, &digest(&unit)).is_some_and(|anchor| anchor.places.contains(&place_of)), "the anchor registers the place");
    let again = two.backfill_scope(&files, Some(&ground)).await.unwrap();
    assert_eq!((again.registered, again.parts), (0, 1), "a second pass registers nothing and covers the part again");
}

/// SHARD-v2 §5.1 §6 step 2 (R56): a scan with no staging ground covers the files but not the staged parts: an owner that holds
/// some is not durable, and home does not switch on it; an owner that holds none has none to read.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s6_a_scan_that_did_not_read_the_staged_parts_is_not_durable() {
    use rtdb_tx::publication::{Part, PartCell, PartKey};
    let (_database, mut home, mut two) = defined().await;
    register_units(&mut home, &mut two).await;
    let files = Files::of(Vec::new());
    assert!(two.backfill_scope(&files, None).await.unwrap().complete(), "an owner that holds no staged part has none to read");

    let (ground, id) = (super::staged::ground(), super::staged::publication(&two));
    let place = name_in(two.head().snapshot().lineage_keys(), 0x80);
    let cell = super::staged::cell_of(&two, &place, b"row");
    let part = Part::new(Vec::new(), vec![put_with(&place, b"row", &[], None)], None).unwrap();
    let root = two.head().meta.staging_root().clone();
    let (_, edit) = ground.directory()
        .stage(&root, &id, PartKey { cell: PartCell::at(cell), name: vec![1] }, None, part, ground.limit, None).await.unwrap();
    ground.pages.finish().await.unwrap();
    two.commit_staging_edit(edit.expect("a new part edits the root")).await.unwrap();
    let scanned = two.backfill_scope(&files, None).await.unwrap();
    assert_eq!(scanned.deferred, 1);
    assert!(!scanned.complete(), "the parts were not read");

    home.commit_staging_edit({
        let root = home.head().meta.staging_root().clone();
        let near = name_in(home.head().snapshot().lineage_keys(), 0xC0);
        let part = Part::new(Vec::new(), vec![put_with(&near, b"row", &[], None)], None).unwrap();
        let key = PartKey { cell: PartCell::at(super::staged::cell_of(&home, &near, b"row")), name: vec![2] };
        let (_, edit) = ground.directory().stage(&root, &id, key, None, part, ground.limit, None).await.unwrap();
        ground.pages.finish().await.unwrap();
        edit.expect("a new part edits the root")
    }).await.unwrap();
    let purges = Arc::new(Purges::default());
    let jobs = ScopeJobs { backfill: Arc::new(Files::of(Vec::new())), receipts: purges.clone(), retained: purges };
    let report = home.run_scope_job(OwedScope::Backfill, &jobs, None).await.unwrap();
    assert!(report.waiting && !report.switched, "home waits for a pass that reads its staged parts");
}

/// SHARD-v2 §5.1 §6 (R56): the operator's switch-over is idempotent. The first call appends `Registering`, which every shard
/// folds; a repeated call appends nothing and answers the stage; once home's scan migrated, it answers `Scoped`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s6_the_operator_s_switch_over_is_idempotent_and_reports_its_stage() {
    let (_database, mut home, mut two) = defined().await;
    let first = home.advance_scope().await.unwrap();
    assert_eq!(first.stage, ScopeStage::Registering);
    assert!(first.switched.is_some(), "the first call appends the switch");
    two.catch_up().await.unwrap();
    assert!(two.head().meta.shard_placement().registers_units(), "every shard folds it");
    let again = home.advance_scope().await.unwrap();
    assert_eq!(again, crate::ScopeAdvance { stage: ScopeStage::Registering, switched: None }, "a repeated call appends nothing");
    assert!(home.migrate_scope().await.unwrap().is_some(), "home's own scan due appends Scoped");
    assert_eq!(home.advance_scope().await.unwrap(), crate::ScopeAdvance { stage: ScopeStage::Scoped, switched: None });
    assert!(two.advance_scope().await.is_err(), "only home switches the database");
}
