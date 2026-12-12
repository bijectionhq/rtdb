//! A shard's scoped-erase jobs (SHARD-v2 §5.1 §2, K4, R56): the stale-freeze clear and the post-purge compaction, and a fork
//! member's derived erase run end to end. The fixtures are guesses and unrun.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
};

use async_trait::async_trait;
use rtdb_fold_core::erasure::FamilyErase;
use rtdb_fold_persisted::history::{AnchorAttempt, AnchorChange, UnitAnchor};
use rtdb_format::log_record::shard::FreezeAttempt;
use rtdb_format::log_record::shard::XactOutcome;
use rtdb_tx::{anchors::AnchorCommit, request::FamilyResolution};
use rtdb_value::unit_digest::UnitAnchorKey;

use super::{
    executor::{cross_frames, family_before_erase, root_erases},
    expiring::{applied, judged, typed},
    placed::{anchored, defined, name_in, put_with, register_units, unit_anchored_at},
    *,
};
use crate::{CompactionDebt, PurgeReceipts, ScopeDues, ScopeJobs, owner::writer::compaction_debt};
use rtdb_writer::due::{DuePurpose, DueReporter, DueSet, OwedScope, ReportPosition, ScopeJobDue};

/// Folds `change` into `writer`'s own anchor table, as an owner that had folded the records of it holds it.
fn inject(writer: &mut ShardWriter, unit: &UnitAnchorKey, change: AnchorChange) {
    let meta = writer.head().meta.fold_anchor(unit, &change).unwrap();
    writer.rebase(writer.head().clone().with_meta(Arc::new(meta))).unwrap();
}

fn key(unit: &[u8]) -> UnitAnchorKey { UnitAnchorKey::of(unit).unwrap() }

fn anchor_of(writer: &ShardWriter, unit: &UnitAnchorKey) -> Option<UnitAnchor> {
    writer.head().meta.shard_placement().unit_scopes().anchor(unit).cloned()
}

fn debt(writer: &ShardWriter, erase: Version) -> CompactionDebt {
    let head = writer.head();
    compaction_debt(head, head, head.meta.shard_placement(), writer.shard(), erase)
}

/// Purge receipts that landed for exactly `landed`.
#[derive(Default)]
struct Purges {
    landed: BTreeSet<u64>,
}

#[async_trait]
impl PurgeReceipts for Purges {
    async fn purged(&self, positions: &BTreeSet<u64>) -> Result<BTreeSet<u64>> {
        Ok(positions.intersection(&self.landed).copied().collect())
    }
}

/// `writer` as the flush that writes its root leaves it (SHARD-v2 §5.1 §2): its catalog's image records its head, so the anchor
/// table the root names holds the head's rows. GUESS: no page is stored; the image holds the rows in memory, as a written root's
/// does, which supplies the anchor table for a compaction judgement.
fn rooted(writer: &mut ShardWriter) {
    let catalog = writer.head().catalog().with_head_image(&writer.head().meta).unwrap();
    writer.rebase(writer.head().clone().with_catalog(Arc::new(catalog))).unwrap();
}

/// SHARD-v2 §5.1 K4, X8: the owner of an anchor clears a freeze whose coordinator died, once `slot_window_max` passed since
/// it, by the plan it names; a freeze younger than the bound is a live coordinator's and stands, a freeze of another plan stays,
/// and a shard that does not own the anchor selects none.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn k4_a_stale_freeze_is_cleared_by_its_anchor_s_owner_after_x8_and_a_live_one_is_not() {
    let (_database, mut home, mut two) = defined().await;
    register_units(&mut home, &mut two).await;
    let (stale, live) = (key(&unit_anchored_at(&home, ShardId::HOME)), {
        let placement = home.head().meta.shard_placement().clone();
        let other = (0u32..).map(|number| [unit_anchored_at(&home, ShardId::HOME), number.to_be_bytes().to_vec()].concat())
            .find(|unit| placement.owner(key(unit).cell()).shard == ShardId::HOME && key(unit) != key(&unit_anchored_at(&home, ShardId::HOME)))
            .unwrap();
        key(&other)
    });
    let now = home.head().cut().system_time.0;
    let (stale_plan, live_plan) = ([7; 32], [8; 32]);
    inject(&mut home, &stale, AnchorChange::Erasing { plan: stale_plan, since_micros: now - 6_000_000, attempt: AnchorAttempt::Unqualified });
    inject(&mut home, &live, AnchorChange::Erasing { plan: live_plan, since_micros: now, attempt: AnchorAttempt::Unqualified });

    let (plans, before) = home.stale_freezes(Timestamp(now));
    assert_eq!(plans, BTreeMap::from([((stale_plan, None), vec![stale])]), "only the freeze older than X8 is stale");
    assert_eq!(before.0, now - 5_000_000);
    inject(&mut two, &stale, AnchorChange::Erasing { plan: stale_plan, since_micros: now - 6_000_000, attempt: AnchorAttempt::Unqualified });
    assert!(two.stale_freezes(Timestamp(now)).0.is_empty(), "a shard that does not own the anchor clears no freeze of it");

    let wrong = home.commit_anchors(AnchorCommit::Clear { plan: [9; 32], attempt: None, units: vec![stale], before }).await;
    assert!(wrong.is_ok(), "a clear of another plan is decided and changes nothing");
    home.catch_up().await.unwrap();
    assert!(anchor_of(&home, &stale).is_some_and(|anchor| anchor.erasing.is_some()), "another plan's clear leaves the freeze");

    assert_eq!(home.clear_stale_freezes(Timestamp(now)).await.unwrap(), 1);
    home.catch_up().await.unwrap();
    assert_eq!(anchor_of(&home, &stale).unwrap().erasing, None, "the stale freeze is cleared");
    assert_eq!(anchor_of(&home, &stale).unwrap().plans, vec![stale_plan], "the plan history keeps the cleared plan");
    assert!(anchor_of(&home, &live).is_some_and(|anchor| anchor.erasing.is_some_and(|erasing| erasing.plan == live_plan)), "a live freeze stands");
    assert_eq!(home.clear_stale_freezes(Timestamp(now)).await.unwrap(), 0, "nothing stale is left to clear");
}

/// SHARD-v2 §5.1 K4: a clear of a freeze whose erase closed the unit in the meantime changes nothing: only an open, frozen anchor
/// of the named plan clears.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn k4_a_clear_leaves_a_closed_unit_s_anchor_as_it_is() {
    let (_database, mut home, mut two) = defined().await;
    register_units(&mut home, &mut two).await;
    let unit = key(&unit_anchored_at(&home, ShardId::HOME));
    inject(&mut home, &unit, AnchorChange::Erasing { plan: [7; 32], since_micros: 1, attempt: AnchorAttempt::Unqualified });
    inject(&mut home, &unit, AnchorChange::Close { plan: [7; 32], at: 9, attempt: AnchorAttempt::Unqualified });
    assert!(home.stale_freezes(home.head().cut().system_time).0.is_empty(), "a closed unit holds no freeze to clear");
    home.commit_anchors(AnchorCommit::Clear { plan: [7; 32], attempt: None, units: vec![unit], before: Timestamp(i64::MAX) }).await.unwrap();
    home.catch_up().await.unwrap();
    assert_eq!(anchor_of(&home, &unit).unwrap().closed, Some(9));
}

/// SHARD-v2 §2: once a closed unit's purge receipt landed, its anchor is compacted in the live row, and the root the owner wrote
/// before still holds its older row until the owner's next root, whose anchor table holds the tombstone alone; a unit whose receipt
/// has not landed keeps its row, and the tombstone holds no place id.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s2_compaction_leaves_no_place_ids_once_the_purge_receipt_landed() {
    let (_database, mut home, mut two) = defined().await;
    register_units(&mut home, &mut two).await;
    let (purged, waiting) = (key(&unit_anchored_at(&home, ShardId::HOME)), {
        let placement = home.head().meta.shard_placement().clone();
        let first = key(&unit_anchored_at(&home, ShardId::HOME));
        key(&(0u32..).map(|number| [unit_anchored_at(&home, ShardId::HOME), number.to_be_bytes().to_vec()].concat())
            .find(|unit| placement.owner(key(unit).cell()).shard == ShardId::HOME && key(unit) != first).unwrap())
    });
    let place = rtdb_value::id::Place::At([0x5a, 0x6b, 0x7c, 0x8d]);
    for (unit, at) in [(purged, 9), (waiting, 12)] {
        inject(&mut home, &unit, AnchorChange::Register { place });
        inject(&mut home, &unit, AnchorChange::Erasing { plan: [7; 32], since_micros: 1, attempt: AnchorAttempt::Unqualified });
        inject(&mut home, &unit, AnchorChange::Close { plan: [7; 32], at, attempt: AnchorAttempt::Unqualified });
    }
    rooted(&mut home);
    assert_eq!(debt(&home, Version(9)), CompactionDebt::Owed);
    let receipts = Purges { landed: BTreeSet::from([9, 12]) };
    let reader = home.reader();
    let placed = home.epoch();
    let installed = std::time::Instant::now();
    reader.lock_trim().await.install(
        crate::owner::monitor::retention::OwnerRetentionEpoch { placement: placed, installed: WriterEpoch(100) }, Version(0), installed,
    );
    let error = home.compact_purged(Version(9), &receipts).await.unwrap_err();
    assert_eq!(error.code, rtdb_writer::errors::INCOMPLETE);
    assert_eq!(debt(&home, Version(9)), CompactionDebt::Owed);

    let elapsed = crate::owner::monitor::retention::RESEAT_TRIM_WAIT;
    reader.lock_trim().await.install(
        crate::owner::monitor::retention::OwnerRetentionEpoch { placement: placed, installed: WriterEpoch(101) }, Version(0), installed - elapsed,
    );
    assert_eq!(home.compact_purged(Version(9), &receipts).await.unwrap(), 1, "only the unit named by this due compacts");
    home.catch_up().await.unwrap();
    let tombstone = anchor_of(&home, &purged).unwrap();
    assert!(tombstone.compacted && tombstone.places.is_empty() && tombstone.children.is_empty() && tombstone.parent.is_none(),
        "the live row holds no place id: {tombstone:?}");
    assert_eq!((tombstone.closed, tombstone.plans.clone()), (Some(9), vec![[7; 32]]));
    assert!(!anchor_of(&home, &waiting).unwrap().compacted && anchor_of(&home, &waiting).unwrap().places.contains(&place));
    assert_eq!(debt(&home, Version(9)), CompactionDebt::Reroot);
    assert_eq!(home.head().catalog().anchor_table().rows()[&purged].places, BTreeSet::from([place]));
    rooted(&mut home);
    assert_eq!(debt(&home, Version(9)), CompactionDebt::Clean);
    assert_eq!(home.head().catalog().anchor_table().rows().get(&purged), Some(&tombstone));
    assert!(home.head().catalog().anchor_table().rows()[&waiting].places.contains(&place), "an unpurged unit's row stays");
    assert_eq!(home.compact_purged(Version(9), &receipts).await.unwrap(), 0, "a compacted anchor is compacted once");
    assert_eq!(home.compact_purged(Version(12), &Purges::default()).await.unwrap(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_scope_compaction_for_an_earlier_erase_preserves_the_anchor_at_its_predecessor() {
    let (_database, mut home, mut two) = defined().await;
    register_units(&mut home, &mut two).await;
    let unit = key(&unit_anchored_at(&home, ShardId::HOME));
    let place = rtdb_value::id::Place::At([0x5a, 0x6b, 0x7c, 0x8d]);
    inject(&mut home, &unit, AnchorChange::Register { place });
    inject(&mut home, &unit, AnchorChange::Erasing { plan: [7; 32], since_micros: 1, attempt: AnchorAttempt::Unqualified });
    inject(&mut home, &unit, AnchorChange::Close { plan: [7; 32], at: 12, attempt: AnchorAttempt::Unqualified });

    home.commit_anchors(AnchorCommit::Compact { erase: 9, units: vec![unit] }).await.unwrap();
    home.catch_up().await.unwrap();
    let anchor = anchor_of(&home, &unit).unwrap();
    assert_eq!(anchor.closed, Some(12));
    assert!(!anchor.compacted && anchor.places.contains(&place));
    assert_eq!(home.compact_purged(Version(12), &Purges { landed: BTreeSet::from([12]) }).await.unwrap(), 1);
    home.catch_up().await.unwrap();
    assert!(anchor_of(&home, &unit).unwrap().compacted);
}

/// SHARD-v2 §2 (R56; unrun): an owner whose root names an anchor table that holds no row of the purged unit, as a Bloom miss
/// finds it, has no root to write: the compaction is done once the live row is.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s2_an_owner_whose_root_holds_no_purged_unit_writes_no_root() {
    let (_database, mut home, mut two) = defined().await;
    register_units(&mut home, &mut two).await;
    rooted(&mut home);
    let unit = {
        let placement = home.head().meta.shard_placement().clone();
        let anchored = home.head().catalog().anchor_table().rows().clone();
        key(&(0u32..).map(|number| [unit_anchored_at(&home, ShardId::HOME), number.to_be_bytes().to_vec()].concat())
            .find(|unit| placement.owner(key(unit).cell()).shard == ShardId::HOME && !anchored.contains_key(&key(unit))).unwrap())
    };
    inject(&mut home, &unit, AnchorChange::Register { place: rtdb_value::id::Place::Home });
    inject(&mut home, &unit, AnchorChange::Erasing { plan: [7; 32], since_micros: 1, attempt: AnchorAttempt::Unqualified });
    inject(&mut home, &unit, AnchorChange::Close { plan: [7; 32], at: 9, attempt: AnchorAttempt::Unqualified });
    let due = ScopeJobDue::compaction(ShardId::HOME, uuid::Uuid::nil(), 9);
    let report = home.run_scope_job(&due, &jobs_over(Arc::new(Purges { landed: BTreeSet::from([9]) }))).await.unwrap();
    assert_eq!((report.compacted, report.waiting), (1, false));
    assert!(anchor_of(&home, &unit).unwrap().compacted, "the live row is compacted");
    assert_eq!(debt(&home, Version(9)), CompactionDebt::Clean);
}

#[tokio::test]
async fn a_clean_unlisted_root_does_not_settle_a_compaction() {
    let (_database, mut home, mut two) = defined().await;
    register_units(&mut home, &mut two).await;
    let unit = key(&unit_anchored_at(&home, ShardId::HOME));
    inject(&mut home, &unit, AnchorChange::Register { place: rtdb_value::id::Place::At([0x5a, 0x6b, 0x7c, 0x8d]) });
    inject(&mut home, &unit, AnchorChange::Close { plan: [7; 32], at: 9, attempt: AnchorAttempt::Unqualified });
    rooted(&mut home);
    let listed = home.head().clone();
    assert_eq!(debt(&home, Version(9)), CompactionDebt::Owed);
    inject(&mut home, &unit, AnchorChange::Compact);
    assert_eq!(debt(&home, Version(9)), CompactionDebt::Reroot);
    rooted(&mut home);
    let current = home.head();
    let placement = current.meta.shard_placement();
    assert_eq!(compaction_debt(&listed, current, placement, ShardId::HOME, Version(9)), CompactionDebt::Reroot);
    assert_eq!(compaction_debt(&listed, current, placement, ShardId::HOME, Version(12)), CompactionDebt::Clean);
    assert_eq!(compaction_debt(current, current, placement, ShardId::HOME, Version(9)), CompactionDebt::Clean);
}

/// SHARD-v2 §5.1 K12 (R56; unrun, the fixture's family root is the ledger fixture's): a fork member resolves a family erase by a
/// derived scoped `Xact` of its own, which gates no grant and closes the unit at the member's anchor and at the owner of the
/// place its row lies in; once the member's purge receipt landed, the member compacts the anchor of its inherited reference.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn k12_a_fork_member_derives_the_family_erase_and_compacts_its_anchor_after_its_purge() {
    let (database, mut home, mut two) = defined().await;
    register_units(&mut home, &mut two).await;
    let (own, root) = (uuid::Uuid::from_u128(0xd0), uuid::Uuid::from_u128(0xd1));
    let (family, marks) = family_before_erase(&database, own, root).await;
    home.with_family(Arc::clone(&family));
    two.with_family(Arc::clone(&family));

    let far = name_in(two.head().snapshot().lineage_keys(), 0x80);
    let unit = unit_anchored_at(&two, ShardId::HOME);
    let unit_digest = key(&unit);
    let write = anchored(&two, typed(&two, 2, Vec::new(), vec![put_with(&far, b"r1", &[&unit], None)]));
    assert!(applied(&judged(&mut two, write).await), "the member's row of the unit lands and registers its place");
    home.catch_up().await.unwrap();
    two.catch_up().await.unwrap();
    let registered = anchor_of(&home, &unit_digest).unwrap().places;
    assert!(!registered.is_empty());

    root_erases(&database, &marks, root, &[&unit]).await;
    let erase = FamilyErase { issuer: *root.as_bytes(), position: 4, units: BTreeSet::from([unit_digest.digest().0]), anchors: BTreeSet::from([unit_digest]) };
    home.derive_erase(&FamilyResolution { erase }).await.unwrap();
    assert!(database.home.uncommitted_globals().is_empty(), "the derived erase gates no grant");
    assert!(cross_frames(&database).iter().any(|(_, _, record)| matches!(record,
        ShardRecord::Xact { outcome: XactOutcome::Commit, scoped: Some(scope), .. }
            if scope.units == vec![unit_digest] && scope.resolves == Some((*root.as_bytes(), 4)))), "the member's own Xact names the erase it resolves");
    home.catch_up().await.unwrap();
    two.catch_up().await.unwrap();
    let closed = anchor_of(&home, &unit_digest).unwrap();
    assert!(closed.closed.is_some() && closed.erasing.is_none(), "the anchor closed under the derived erase");
    assert!(two.head().meta.shard_placement().is_unit_erased(&unit_digest.digest().0), "the owner of the family's place folded the closure");

    rooted(&mut home);
    let receipts = Purges { landed: BTreeSet::from([closed.closed.unwrap()]) };
    assert_eq!(home.compact_purged(Version(closed.closed.unwrap()), &receipts).await.unwrap(), 1);
    home.catch_up().await.unwrap();
    let tombstone = anchor_of(&home, &unit_digest).unwrap();
    assert!(tombstone.compacted && tombstone.places.is_empty(), "the member's anchor holds no place id after its purge: {tombstone:?}");
    assert_eq!(debt(&home, Version(closed.closed.unwrap())), CompactionDebt::Reroot);
    rooted(&mut home);
    assert_eq!(home.head().catalog().anchor_table().rows().get(&unit_digest), Some(&tombstone),
        "the member's next root holds the inherited reference as the tombstone");
}

/// A due reporter that records what is armed, in order, as the pool's would arm it.
#[derive(Default)]
struct Armed(Mutex<Vec<(uuid::Uuid, ScopeJobDue, i64)>>);

impl Armed {
    fn jobs(&self) -> Vec<(uuid::Uuid, ScopeJobDue, i64)> { self.0.lock().unwrap().clone() }
}

impl DueReporter for Armed {
    fn armed_scope_jobs(&self, issuer: uuid::Uuid) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<ScopeJobDue>>> + Send + '_>> {
        Box::pin(async move { Ok(self.jobs().into_iter().filter_map(|(db, due, _)| (db == issuer).then_some(due)).collect()) })
    }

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

#[derive(Default)]
struct FailFirstArm {
    failed: std::sync::atomic::AtomicBool,
    armed: Armed,
}

impl DueReporter for FailFirstArm {
    fn report<'a>(
        &'a self, database: uuid::Uuid, position: ReportPosition, set: &'a DueSet,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + Send + 'a>> {
        Box::pin(async move {
            if !self.failed.swap(true, std::sync::atomic::Ordering::Relaxed) {
                return Err(Anomaly::from_code(TEST_UNREADABLE, "The due sink is temporarily unavailable"));
            }
            self.armed.report(database, position, set).await
        })
    }
}

#[tokio::test]
async fn a_receiver_arms_and_clears_a_carried_freeze_before_it_can_adopt() {
    let (database, mut home, mut two) = defined().await;
    register_units(&mut home, &mut two).await;
    let moved = key(b"\xc0r97-cell/carried-freeze");
    let since = home.head().cut().system_time.0 - 6_000_000;
    let attempt = FreezeAttempt { coordinator: ShardId::HOME, epoch: home.epoch(), h: home.applied_through().0 };
    inject(&mut home, &moved, AnchorChange::Erasing { plan: [7; 32], since_micros: since, attempt: AnchorAttempt::Known(attempt) });
    let handoff = split(&database.home, &mut home, ShardId(3), vec![quarter(0xc0)]).await.unwrap();
    let reporter = Arc::new(FailFirstArm::default());
    let issuer = uuid::Uuid::from_u128(0xd0);
    let mut receiver = ShardWriter::new(super::topology::parts(&database, ShardId(3), 1).await)
        .unwrap().with_scope_dues(Some(ScopeDues::new(reporter.clone(), issuer)));
    let (tail, _) = crate::multi::own::own_log::stage_adoption(
        database.home.complete_through(handoff.giver, handoff.place), database.log.as_ref(), database.log.as_ref(),
        home.head(), &handoff, &mut receiver, Version(0), super::topology::ROOMY, &crate::NamedFloors::none(),
    ).await.unwrap();

    assert_eq!(receiver.append_adopted(handoff.place, handoff.giver, None, tail.clone()).await.unwrap_err().code, TEST_UNREADABLE);
    assert!(!receiver.adopted(handoff.place));
    receiver.append_adopted(handoff.place, handoff.giver, None, tail).await.unwrap().unwrap();
    assert!(anchor_of(&receiver, &moved).unwrap().frozen_under(&[7; 32], attempt));
    let jobs = reporter.armed.jobs();
    let [(armed_issuer, due, at)] = jobs.as_slice() else { panic!("one clear due: {jobs:?}") };
    assert_eq!((*armed_issuer, Some(due.owner), due.job, *at), (issuer, Some(ShardId(3)), OwedScope::FreezeClear, since + 5_000_000));
    let report = receiver.run_scope_job(due, &jobs_over(Arc::new(Purges::default()))).await.unwrap();
    assert_eq!((report.cleared, report.waiting), (1, false));
    assert_eq!(anchor_of(&receiver, &moved).unwrap().erasing, None);
}

#[tokio::test]
async fn a_seat_rearms_only_its_own_freezes_and_closed_anchors() {
    let (_database, mut home, mut two) = defined().await;
    register_units(&mut home, &mut two).await;
    let local = key(&unit_anchored_at(&home, ShardId::HOME));
    let remote = key(&unit_anchored_at(&home, ShardId(2)));
    let placement = home.head().meta.shard_placement().clone();
    let base = unit_anchored_at(&home, ShardId::HOME);
    let units: Vec<_> = (0_u32..).map(|number| key(&[base.as_slice(), &number.to_be_bytes()].concat()))
        .filter(|unit| *unit != local && placement.owner(unit.cell()).shard == ShardId::HOME)
        .take(3).collect();
    let [closed, stale_root, clean_root] = units.as_slice() else { unreachable!() };
    let time = home.head().cut().system_time.0;
    inject(&mut home, &local, AnchorChange::Erasing { plan: [7; 32], since_micros: time, attempt: AnchorAttempt::Unqualified });
    for (unit, at) in [(closed, 8), (stale_root, 9), (clean_root, 10), (&remote, 11)] {
        inject(&mut home, unit, AnchorChange::Close { plan: [8; 32], at, attempt: AnchorAttempt::Unqualified });
    }
    inject(&mut home, clean_root, AnchorChange::Compact);
    rooted(&mut home);
    inject(&mut home, stale_root, AnchorChange::Compact);
    let reporter = Arc::new(Armed::default());
    let issuer = uuid::Uuid::from_u128(0xd0);
    let home = home.with_scope_dues(Some(ScopeDues::new(reporter.clone(), issuer)));
    home.arm_folded_scope_jobs().await.unwrap();
    let jobs: Vec<_> = reporter.jobs().into_iter().map(|(issuer, due, at)| (issuer, Some(due.owner), due.job, due.erase, at)).collect();
    assert_eq!(jobs, [
        (issuer, Some(ShardId::HOME), OwedScope::FreezeClear, 0, time + 5_000_000),
        (issuer, Some(ShardId::HOME), OwedScope::Compaction, 8, 0),
        (issuer, Some(ShardId::HOME), OwedScope::Compaction, 9, 0),
    ]);
}

#[tokio::test]
async fn an_owner_arms_only_the_newly_folded_closure_of_its_own_anchor() {
    use rtdb_tx::transact::{Applied, Effect};

    let (_database, mut home, mut two) = defined().await;
    register_units(&mut home, &mut two).await;
    let local = key(&unit_anchored_at(&home, ShardId::HOME));
    let remote = key(&unit_anchored_at(&home, ShardId(2)));
    let change = AnchorChange::Close { plan: [7; 32], at: 9, attempt: AnchorAttempt::Unqualified };
    inject(&mut home, &local, change.clone());
    inject(&mut home, &remote, change.clone());
    let applied = Applied { receipt: None, effects: vec![
        Effect::Anchor { unit: local, change: change.clone() },
        Effect::Anchor { unit: remote, change },
    ], staged: None };
    let reporter = Arc::new(Armed::default());
    let issuer = uuid::Uuid::from_u128(0xd0);
    let home = home.with_scope_dues(Some(ScopeDues::new(reporter.clone(), issuer)));
    home.arm_applied_scope_jobs(&applied).await;
    let jobs = reporter.jobs();
    let [(armed_issuer, due, at)] = jobs.as_slice() else { panic!("one owned close: {jobs:?}") };
    assert_eq!((*armed_issuer, Some(due.owner), due.job, due.erase, *at), (issuer, Some(ShardId::HOME), OwedScope::Compaction, 9, 0));
}

fn jobs_over(purges: Arc<Purges>) -> ScopeJobs { ScopeJobs { receipts: purges } }

#[tokio::test]
async fn a_seated_owner_picks_only_its_current_streams_purged_compactions() {
    let (_database, _home, two) = defined().await;
    let issuer = uuid::Uuid::from_u128(0xd0);
    let database = two.head().meta.shard_placement().stream_of(ShardId(2)).map_or(issuer, |stream| stream.database());
    let purged = ScopeJobDue::compaction(ShardId(2), database, 9);
    let waiting = ScopeJobDue::compaction(ShardId(2), database, 10);
    let other = ScopeJobDue::compaction(ShardId::HOME, issuer, 9);
    let old_stream = ScopeJobDue::compaction(ShardId(2), uuid::Uuid::from_u128(0xdead), 9);
    let armed = Arc::new(Armed::default());
    for due in [purged, waiting, other, old_stream] {
        armed.arm_scope_job(issuer, due, 0).await.unwrap();
    }
    let two = two.with_scope_dues(Some(ScopeDues::new(armed, issuer)));
    let jobs = jobs_over(Arc::new(Purges { landed: BTreeSet::from([9]) }));
    assert_eq!(two.scheduled_scope_jobs(&jobs).await.unwrap(), vec![purged]);
}

/// SHARD-v2 §5.1 R56 (unrun): a job the due runner fires runs what it owes and answers whether work is left: a freeze clear clears the
/// stale freeze and waits on the live one; a compaction compacts what its receipts allow; a database never placed, which registers
/// no unit, owes no clear and no compaction.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r56_a_fired_job_runs_what_it_owes_and_answers_whether_work_is_left() {
    let jobs = jobs_over(Arc::new(Purges::default()));
    let freeze = ScopeJobDue::freeze_clear(ShardId::HOME, uuid::Uuid::nil());
    let compact = ScopeJobDue::compaction(ShardId::HOME, uuid::Uuid::nil(), 9);
    let (_never, mut alone) = super::executor::placed(1, super::executor::plain, Arc::new(NoClaims)).await;
    let mut lone = alone.remove(0);
    assert!(!lone.head().meta.shard_placement().registers_units(), "a database never placed registers nothing");
    assert_eq!(lone.run_scope_job(&freeze, &jobs).await.unwrap(), crate::JobsReport::default(), "nothing owed before the first Place");
    assert_eq!(lone.run_scope_job(&compact, &jobs).await.unwrap(), crate::JobsReport::default());

    let (_database, mut home, mut two) = defined().await;
    register_units(&mut home, &mut two).await;
    let (stale, live) = (key(&unit_anchored_at(&home, ShardId::HOME)), {
        let placement = home.head().meta.shard_placement().clone();
        let first = key(&unit_anchored_at(&home, ShardId::HOME));
        key(&(0u32..).map(|number| [unit_anchored_at(&home, ShardId::HOME), number.to_be_bytes().to_vec()].concat())
            .find(|unit| placement.owner(key(unit).cell()).shard == ShardId::HOME && key(unit) != first).unwrap())
    });
    let now = home.head().cut().system_time.0;
    inject(&mut home, &stale, AnchorChange::Erasing { plan: [7; 32], since_micros: now - 6_000_000, attempt: AnchorAttempt::Unqualified });
    inject(&mut home, &live, AnchorChange::Erasing { plan: [8; 32], since_micros: now, attempt: AnchorAttempt::Unqualified });
    assert_eq!(home.clear_stale_freezes(Timestamp(now)).await.unwrap(), 1);
    home.catch_up().await.unwrap();
    let first = home.run_scope_job(&freeze, &jobs).await.unwrap();
    assert_eq!((first.cleared, first.waiting), (0, true));
    assert_eq!(first.until, Some(Timestamp(now + 5_000_000)), "which comes due when the live freeze passes the bound");
    home.catch_up().await.unwrap();
    assert_eq!(anchor_of(&home, &stale).unwrap().erasing, None);
    inject(&mut home, &live, AnchorChange::Clear { plan: [8; 32], attempt: AnchorAttempt::Unqualified });
    let second = home.run_scope_job(&freeze, &jobs).await.unwrap();
    assert_eq!((second.cleared, second.waiting, second.until), (0, false, None), "nothing is left for a later fire");
}

#[derive(Clone, Copy)]
enum FirstScopedGrant {
    Clear,
    Stale,
    Refreeze,
    LetStand,
}

struct BeforeScopedGrant {
    inner: Arc<dyn ShardPort>,
    owner: tokio::sync::Mutex<ShardWriter>,
    unit: UnitAnchorKey,
    attempts: Mutex<Vec<FreezeAttempt>>,
    first: FirstScopedGrant,
    joined: Mutex<Vec<usize>>,
    scoped_appends: Mutex<Vec<usize>>,
}

#[async_trait]
impl crate::OwnerPort for BeforeScopedGrant {
    async fn grant(&self, ask: GrantAsk) -> Result<Granted> { self.inner.grant(ask).await }
    async fn submit(&self, batch: FrameBatch) -> Result<Option<Bound>> {
        if batch.frames.iter().any(|frame| matches!(frame.record, Record::Shard(ShardRecord::Xact { scoped: Some(_), .. }))) {
            self.scoped_appends.lock().unwrap().push(batch.frames.len());
        }
        self.inner.submit(batch).await
    }

    async fn forwarded(&self, shard: ShardId, after: Version, globals_after: Version) -> Result<Forwarded> {
        self.inner.forwarded(shard, after, globals_after).await
    }

    async fn reopen(&self, shard: ShardId, epoch: u64, home_epoch: WriterEpoch, after: Version, owed: Vec<Version>) -> Result<Reopened> {
        self.inner.reopen(shard, epoch, home_epoch, after, owed).await
    }

    fn witnessed_lower(&self) -> Timestamp { self.inner.witnessed_lower() }
    fn carried_witness(&self) -> Option<Timestamp> { self.inner.carried_witness() }

    async fn stream_round(&self, shard: ShardId, epoch: u64, home_epoch: WriterEpoch) -> Result<StreamRound> {
        self.inner.stream_round(shard, epoch, home_epoch).await
    }
}

#[async_trait]
impl ShardPort for BeforeScopedGrant {
    async fn ask_erase_turn(&self, ask: crate::AskEraseTurn) -> Result<crate::EraseTurnAnswer> { self.inner.ask_erase_turn(ask).await }
    async fn await_erase_turn(&self, ask: crate::AwaitEraseTurn) -> Result<crate::EraseTurnAnswer> { self.inner.await_erase_turn(ask).await }
    async fn withdraw_erase_turn(&self, ask: crate::AwaitEraseTurn) -> Result<()> { self.inner.withdraw_erase_turn(ask).await }

    async fn grant_erase_xact(&self, mut ask: crate::EraseXactAsk) -> Result<crate::EraseGrant> {
        if let Some(frozen) = ask.frozen.as_mut() {
            let first = {
                let mut joined = self.joined.lock().unwrap();
                joined.push(ask.xact.joined.len());
                joined.len() == 1
            };
            match self.first {
                FirstScopedGrant::Refreeze => {
                    if first {
                        frozen.since = Timestamp::MIN;
                    }
                    return self.inner.grant_erase_xact(ask).await;
                }
                FirstScopedGrant::LetStand => return self.inner.grant_erase_xact(ask).await,
                FirstScopedGrant::Clear | FirstScopedGrant::Stale => {}
            }
            let mut owner = self.owner.lock().await;
            owner.catch_up().await?;
            let erasing = anchor_of(&owner, &self.unit).and_then(|anchor| anchor.erasing);
            let first = self.attempts.lock().unwrap().is_empty();
            if let Some(erasing) = erasing {
                self.attempts.lock().unwrap().push(erasing.attempt.expect("the attempt crossed the owner copy"));
                if first {
                    if matches!(self.first, FirstScopedGrant::Stale) {
                        return Err(crate::stale("Injected stale scoped allocation"));
                    }
                    owner.commit_anchors(AnchorCommit::Clear {
                        plan: erasing.plan, attempt: erasing.attempt, units: vec![self.unit],
                        before: Timestamp(erasing.since_micros + 1),
                    }).await?;
                }
            }
        }
        self.inner.grant_erase_xact(ask).await
    }

    async fn completeness(&self, shard: ShardId, through: Version) -> Result<bool> { self.inner.completeness(shard, through).await }
    async fn xact_ready(&self, version: Version) -> Result<()> { self.inner.xact_ready(version).await }
    async fn xact_end(&self, version: Version) -> Result<XactEnd> { self.inner.xact_end(version).await }
    async fn mark(&self, through: Version, principal: Option<[u8; 32]>) -> Result<Version> { self.inner.mark(through, principal).await }
}

async fn intercept_first_scoped_grant(database: &Database, coordinator: &mut ShardWriter, owner: ShardWriter,
    unit: UnitAnchorKey, clear_first: bool,
) -> Arc<BeforeScopedGrant> {
    let port = Arc::new(BeforeScopedGrant {
        inner: database.port(coordinator.shard()).await, owner: tokio::sync::Mutex::new(owner),
        unit, attempts: Mutex::new(Vec::new()), first: if clear_first { FirstScopedGrant::Clear } else { FirstScopedGrant::Stale },
        joined: Mutex::default(), scoped_appends: Mutex::default(),
    });
    coordinator.submit_through(port.clone());
    port
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn client_refreezes_after_clear_and_commits_on_the_second_attempt() {
    let (database, mut home, mut two) = defined().await;
    register_units(&mut home, &mut two).await;
    let unit = unit_anchored_at(&two, ShardId(2));
    let far = name_in(two.head().snapshot().lineage_keys(), 0x80);
    let put = anchored(&two, typed(&two, 12, Vec::new(), vec![put_with(&far, b"refreeze", &[&unit], None)]));
    assert!(applied(&judged(&mut two, put).await));
    let erase = rtdb_typed::submit::Mutation::Erase(rtdb_typed::submit::EraseUnits {
        units: BTreeSet::from([unit.clone()]), permit: [1; 32], hold: None,
    });
    let request = typed(&home, 13, Vec::new(), vec![erase]);
    let port = intercept_first_scoped_grant(&database, &mut home, two, key(&unit), true).await;

    assert!(applied(&judged(&mut home, request).await));
    let attempts = port.attempts.lock().unwrap();
    assert_eq!(attempts.len(), 2);
    assert!(attempts[1].supersedes(attempts[0]));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn client_reuses_the_standing_freeze_after_a_stale_allocation() {
    let (database, mut home, mut two) = defined().await;
    register_units(&mut home, &mut two).await;
    let unit = unit_anchored_at(&two, ShardId(2));
    let far = name_in(two.head().snapshot().lineage_keys(), 0x80);
    let put = anchored(&two, typed(&two, 12, Vec::new(), vec![put_with(&far, b"refreeze", &[&unit], None)]));
    assert!(applied(&judged(&mut two, put).await));
    let erase = rtdb_typed::submit::Mutation::Erase(rtdb_typed::submit::EraseUnits {
        units: BTreeSet::from([unit.clone()]), permit: [1; 32], hold: None,
    });
    let request = typed(&home, 13, Vec::new(), vec![erase]);
    let port = intercept_first_scoped_grant(&database, &mut home, two, key(&unit), false).await;

    assert!(applied(&judged(&mut home, request).await));
    let attempts = port.attempts.lock().unwrap();
    assert_eq!(attempts.len(), 2);
    assert_eq!(attempts[1], attempts[0]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn k12_refreezes_after_clear_and_records_the_required_resolution() {
    let (database, mut home, mut two) = defined().await;
    register_units(&mut home, &mut two).await;
    let (own, root) = (uuid::Uuid::from_u128(0xe0), uuid::Uuid::from_u128(0xe1));
    let (family, marks) = family_before_erase(&database, own, root).await;
    home.with_family(Arc::clone(&family));
    two.with_family(Arc::clone(&family));
    let unit = unit_anchored_at(&two, ShardId(2));
    let anchor = key(&unit);
    let far = name_in(two.head().snapshot().lineage_keys(), 0x80);
    let put = anchored(&two, typed(&two, 12, Vec::new(), vec![put_with(&far, b"resolve", &[&unit], None)]));
    assert!(applied(&judged(&mut two, put).await));
    root_erases(&database, &marks, root, &[&unit]).await;
    let resolution = FamilyResolution { erase: FamilyErase {
        issuer: *root.as_bytes(), position: 4, units: BTreeSet::from([anchor.digest().0]), anchors: BTreeSet::from([anchor]),
    } };
    let port = intercept_first_scoped_grant(&database, &mut home, two, anchor, true).await;

    home.resolve_family(&resolution).await.unwrap();
    let attempts = port.attempts.lock().unwrap();
    assert_eq!(attempts.len(), 2);
    assert!(attempts[1].supersedes(attempts[0]));
    assert!(cross_frames(&database).iter().any(|(_, _, record)| matches!(record,
        ShardRecord::Xact { outcome: XactOutcome::Commit, scoped: Some(scope), .. }
            if scope.resolves == Some((*root.as_bytes(), 4)))));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r56_scoped_erase_batches_local_writes_and_consumes_joined_only_reply_once() {
    for refreeze_first in [false, true] {
        let (database, mut home, mut two) = defined().await;
        register_units(&mut home, &mut two).await;
        let unit = unit_anchored_at(&two, ShardId(2));
        let far = name_in(two.head().snapshot().lineage_keys(), 0x80);
        let put = anchored(&two, typed(&two, 12, Vec::new(), vec![put_with(&far, b"r56", &[&unit], None)]));
        assert!(applied(&judged(&mut two, put).await));
        let erase = rtdb_typed::submit::Mutation::Erase(rtdb_typed::submit::EraseUnits {
            units: BTreeSet::from([unit.clone()]), permit: [1; 32], hold: None,
        });
        let port = Arc::new(BeforeScopedGrant {
            inner: database.port(home.shard()).await, owner: tokio::sync::Mutex::new(two),
            unit: key(&unit), attempts: Mutex::new(vec![]),
            first: if refreeze_first { FirstScopedGrant::Refreeze } else { FirstScopedGrant::LetStand },
            joined: Mutex::default(), scoped_appends: Mutex::default(),
        });
        home.submit_through(port.clone());
        let local = name_in(home.head().snapshot().lineage_keys(), 0x00);
        let write = anchored(&home, typed(&home, 13, vec![], vec![put_with(&local, b"joined", &[], None)]));
        let erase = typed(&home, 14, vec![], vec![erase]);
        let replies = home.run(&[write, erase]).await;
        assert!(version(&replies[0]) < version(&replies[1]));
        let expected_joined = if refreeze_first { vec![1, 0] } else { vec![1] };
        assert_eq!(*port.joined.lock().unwrap(), expected_joined);
        assert_eq!(*port.scoped_appends.lock().unwrap(), vec![if refreeze_first { 1 } else { 2 }]);
    }
}

struct ParkedAtHome {
    inner: Arc<dyn ShardPort>,
    parked: tokio::sync::Notify,
    withdrew: tokio::sync::Notify,
}

#[async_trait]
impl crate::OwnerPort for ParkedAtHome {
    async fn grant(&self, ask: GrantAsk) -> Result<Granted> { self.inner.grant(ask).await }
    async fn submit(&self, batch: FrameBatch) -> Result<Option<Bound>> { self.inner.submit(batch).await }

    async fn forwarded(&self, shard: ShardId, after: Version, globals_after: Version) -> Result<Forwarded> {
        self.inner.forwarded(shard, after, globals_after).await
    }

    async fn stream_round(&self, shard: ShardId, epoch: u64, home_epoch: WriterEpoch) -> Result<StreamRound> {
        self.inner.stream_round(shard, epoch, home_epoch).await
    }
}

#[async_trait]
impl ShardPort for ParkedAtHome {
    async fn ask_erase_turn(&self, ask: crate::AskEraseTurn) -> Result<crate::EraseTurnAnswer> {
        self.parked.notify_one();
        Ok(crate::EraseTurnAnswer::Parked(crate::EraseTicket { home_epoch: ask.home_epoch, seq: 1 }))
    }

    async fn await_erase_turn(&self, ask: crate::AwaitEraseTurn) -> Result<crate::EraseTurnAnswer> {
        assert!(ask.k_seen.is_none());
        Ok(crate::EraseTurnAnswer::Parked(ask.ticket))
    }

    async fn withdraw_erase_turn(&self, ask: crate::AwaitEraseTurn) -> Result<()> {
        assert_eq!(ask.ticket.seq, 1);
        self.withdrew.notify_one();
        Ok(())
    }

    async fn completeness(&self, shard: ShardId, through: Version) -> Result<bool> {
        self.inner.completeness(shard, through).await
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn seated_writer_answers_an_unrelated_batch_and_withdraws_when_the_parked_caller_leaves() {
    use crate::{LocalHome, RunningShard};
    use std::time::Duration;

    let (database, mut home, mut two) = defined().await;
    register_units(&mut home, &mut two).await;
    let port = Arc::new(ParkedAtHome { inner: database.port(home.shard()).await, parked: Default::default(), withdrew: Default::default() });
    home.submit_through(port.clone());
    let erase = rtdb_typed::submit::Mutation::Erase(rtdb_typed::submit::EraseUnits {
        units: BTreeSet::from([unit_anchored_at(&two, ShardId(2))]), permit: [1; 32], hold: None,
    });
    let erase = typed(&home, 13, vec![], vec![erase]).transact().clone();
    let local = name_in(home.head().snapshot().lineage_keys(), 0x00);
    let write = anchored(&home, typed(&home, 14, vec![], vec![put_with(&local, b"still-running", &[], None)]));
    let seat = RunningShard::spawn(home, Arc::new(LocalHome(Arc::clone(&database.home))), uuid::Uuid::from_u128(8));
    let handle = seat.handle();
    let caller = tokio::spawn({
        let handle = handle.clone();
        async move { handle.transact(vec![erase]).await }
    });
    let bound = Duration::from_secs(3);
    tokio::time::timeout(bound, port.parked.notified()).await.unwrap();
    let answers = tokio::time::timeout(bound, handle.transact(vec![write.transact().clone()])).await.unwrap().unwrap();
    assert!(matches!(answers[0].as_ref().unwrap().outcome, rtdb_tx::transaction_api::settlement::Outcome::Then));
    assert!(!caller.is_finished());
    caller.abort();
    assert!(caller.await.unwrap_err().is_cancelled());
    tokio::time::timeout(bound, port.withdrew.notified()).await.unwrap();
}
