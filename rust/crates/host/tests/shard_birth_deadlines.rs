#![cfg(feature = "hosted")]
#![recursion_limit = "256"]

//! SHARD-v2 R60 P1 §4 "Deadline state", seam D, end to end at N = 2 (UNRUN; fixtures follow `cell.rs`'s custody duty test and are
//! guesses where marked): a fork child of a database of two shards takes each row's deadline slots from the one listing whose share
//! held the row's cell at the birth's `u`, exactly once, rewound to the cut; an owner change after the birth changes nothing.
//!
//! D′ is born here too, through the cell's `Seats::birth` of a `LossSuccessor` (the last test): a deadline on a survivor's cells and
//! one on home's each hold exactly once on it. Not here: a reaction custody slot two custodians held (a place split across two shards
//! needs a cell-range split, which the cell's acts do not offer: `shard_home_loss.rs` splits by cells at the writer and names both
//! custodians of the place at D′, and `fold_persisted::row_deadlines::reaction_cuts::tests::a_birth_joins_the_custody_slots_of_every_holder_into_one_root_with_one_cut`
//! covers the join).

use std::collections::BTreeMap;

use rtdb_cell::lifecycle::shard_topology::{PrefixRange, ShardSplit};
use rtdb_cell::peer::Verdict;
use rtdb_cell::records::LifecycleOutcome;
use rtdb_database::DatabaseHandle;
use rtdb_format::log_record::shard::ShardId;
use rtdb_fold_persisted::row_deadlines::RowDeadlineIndex;
use rtdb_history::row_deadline::{RowAddress, Slot};
use rtdb_log::deadline::RowDeadlineHead;
use rtdb_store::register::Db;
use rtdb_typed::{
    duty::{self, DutyAddress},
    model::TableName,
    submit::{AdapterReceipt, Evidence, Guard, Mutation, PutRow, Submit, SubmitSeal, Term},
};
use rtdb_value::{coord::{DatabaseId, LogId}, labels::DecisionVisibility};

// The cell harness `cell.rs` drives end to end; this binary uses part of it, as `fixtures/mod.rs` is shared.
#[allow(dead_code, unused_imports)]
mod cell_support;
use cell_support::{Cell, Node, now_micros, segment_members};
use rtdb_cell::decide::LossEvidence;

async fn submit(handle: &DatabaseHandle, retry: u8, guards: Vec<Guard>, ops: Vec<Mutation>) -> AdapterReceipt {
    let epoch = handle.adapter_writer().await.unwrap().epoch;
    let request = Submit {
        database_id: LogId::of(DatabaseId(handle.database_id())).bytes(),
        retry_key: vec![retry; 16], guards, ops, alternative: None, within: None,
    };
    handle.adapter_submit(epoch, [4; 32], request, SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted()).await.unwrap().0
}

fn duties() -> TableName { TableName::new("app", "duties").unwrap() }

/// Enrolls a duty at `place`, armed at `at_micros`: its deadline row and the event its arming answered.
async fn enroll(handle: &DatabaseHandle, retry: u8, place: &[u8], at_micros: i64) -> (RowAddress, uuid::Uuid) {
    let address = DutyAddress::new(duties(), place.to_vec(), uuid::Uuid::from_u128(u128::from(retry))).unwrap();
    let enrollment = address.enrollment(b"payload".to_vec(), [b"unit".to_vec()].into(), at_micros).unwrap();
    let row = RowAddress { table: duties().table_ref(), row_key: enrollment.deadline.address.key.bytes.to_vec() };
    let mut ops = enrollment.rows.into_iter().map(|row| Mutation::Put {
        table: duties(),
        row: PutRow {
            id: row.id, place: row.place, units: row.units, valid_from: None, valid_to: None, expires: None,
            columns: row.columns.into_iter().map(|(name, value)| (name, Term::Value(value))).collect(),
        },
    }).collect::<Vec<_>>();
    ops.push(Mutation::RowDeadline(enrollment.deadline));
    let enrolled = submit(handle, retry, vec![enrollment.guard], ops).await;
    let Some(Evidence::Applied { row_deadlines, .. }) = &enrolled.adapter else { panic!("duty enrollment applied") };
    (row, row_deadlines[0].armed.unwrap().event_id)
}

/// The ordinary row deadline slots `db`'s head holds, by row: the duty `PURPOSE` slot of each.
async fn ordinary_slots(node: &Node, db: Db) -> BTreeMap<RowAddress, Option<Slot>> {
    let log = node.log().database(db.0);
    let observed = log.head().await.expect("the database has a head");
    let RowDeadlineHead::Open(roots) = log.read_row_deadline_head(&observed).await.unwrap() else { panic!("the child's deadline head is open") };
    let memory = rtdb_budget::memory::MemoryBudget::new(1 << 24);
    let pool = node.pool();
    let index = RowDeadlineIndex::new(node.storage().row_deadline_store().expect("the cell keeps row deadlines"), &memory, &pool, db);
    index.all_slots(roots).await.unwrap().into_iter()
        .filter(|(row, _)| rtdb_typed::submit::reaction::ReactionAddress::parts(&row.row_key).is_none())
        .map(|(row, slots)| { let slot = slots.get(duty::PURPOSE); (row, slot) })
        .collect()
}

/// A database of two shards holding duties armed on both shares: 8 enrolled before the split (shard 1 adopts its share's slots at the
/// split) and 8 after (each armed in its owner's own database). GUESSED: 16 places spread over both halves of the place space, and a
/// split giving shard 1 every place at or above `0x8000_0000` reaches some of them.
async fn two_shards_with_duties(node: &Node) -> (Db, std::sync::Arc<DatabaseHandle>, Vec<(RowAddress, uuid::Uuid)>) {
    let db = node.create("deadlines-per-share").await.unwrap();
    assert!(matches!(node.wake(db).await.unwrap(), Verdict::Accept { .. }));
    let handle = std::sync::Arc::clone(node.seats().held(db).unwrap().handle());
    let defined = submit(&handle, 1, vec![], vec![Mutation::Define(duty::definition(duties()))]).await;
    assert!(matches!(defined.adapter, Some(Evidence::Applied { .. })));
    let at_micros = now_micros() + 3_600_000_000;
    let mut armed = Vec::new();
    for index in 0..8u8 {
        armed.push(enroll(&handle, 10 + index, format!("before-{index}").as_bytes(), at_micros).await);
    }
    let split = node.acts().split_shards(db, ShardSplit {
        giver: 0, receiver: 1, places: vec![PrefixRange { start: 0x8000_0000, end: None }], node: None, shards: 2,
    }).await.unwrap();
    assert!(matches!(split, LifecycleOutcome::ShardSplit { receiver: 1, .. }));
    for index in 0..8u8 {
        armed.push(enroll(&handle, 30 + index, format!("after-{index}").as_bytes(), at_micros).await);
    }
    (db, handle, armed)
}

/// R60 P1 §4: a row deadline armed on shard 1's cells and one armed on home's both survive a fork of the database of two shards, each
/// taken from its own listing, exactly once: the child holds one slot per armed row, armed with the event its arming answered, and
/// no other ordinary row (a giver's stale copy of a cell it gave away is never taken).
#[tokio::test(flavor = "multi_thread")]
async fn row_deadlines_armed_on_each_share_survive_a_fork_each_from_its_own_listing_once() {
    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let (db, handle, armed) = two_shards_with_duties(&node).await;
    let reads = handle.shard_reads().await.unwrap().expect("a database of two shards has shard reads");
    let mut shares = BTreeMap::<ShardId, usize>::new();
    for (row, _) in &armed {
        let holder = *reads.deadline_holders(db.0, &row.table, &row.row_key).unwrap().one().expect("an ordinary row has one holder");
        *shares.entry(holder.shard).or_default() += 1;
    }
    drop(reads);
    assert!(shares.get(&ShardId::HOME).is_some_and(|count| *count > 0) && shares.get(&ShardId(1)).is_some_and(|count| *count > 0),
        "GUESSED fixture: duties lie on both shares: {shares:?}");

    let (child, _) = node.fork(db, "deadlines-child", None, None).await.unwrap();
    let inherited = ordinary_slots(&node, child).await;
    assert_eq!(inherited.len(), armed.len(), "one slot per armed row, none doubled or brought back: {inherited:?}");
    for (row, event) in &armed {
        assert!(matches!(inherited.get(row), Some(Some(Slot::Armed(slot))) if slot.event_id == *event),
            "{row:?} is inherited armed with the event of its arming");
    }
    node.kill().await;
}

/// R60 RE5(b), P1 §4: a fork child born on the catalog composed from every listing of a database of two shards is re-purged before
/// its head is adopted, so the birth succeeds through the re-purge; the erased row reads absent in the child at its cut and at its
/// head, and the erase job, run again, reaches the child and its audit finds no erased version in any file the child inherited.
/// GUESSED fixtures: the `docs` rows of `Node::put` survive a split, the fork at the cut before the erase is still retained, and
/// the child is a member of the parent's erase family as a single-root fork child is.
#[tokio::test(flavor = "multi_thread")]
async fn a_fork_child_s_composed_files_are_re_purged_before_it_serves() {
    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let parent = node.create("re-purged-parent").await.unwrap();
    node.put(parent, &[(1, "personal"), (2, "kept")]).await.unwrap();
    let split = node.acts().split_shards(parent, ShardSplit {
        giver: 0, receiver: 1, places: vec![PrefixRange { start: 0x8000_0000, end: None }], node: None, shards: 2,
    }).await.unwrap();
    assert!(matches!(split, LifecycleOutcome::ShardSplit { receiver: 1, .. }));
    let before_erase = node.head_evidence(parent).await.unwrap().position;
    node.erase(parent, &[1]).await.unwrap();
    let time = rtdb_log::KeeperTime::new(&node.log().database(parent.0));
    rtdb_erasure::Collector::over(&node.collection().erasure(node.storage()), time.clone()).run_erasures(parent.0).await.unwrap();

    let (child, _) = node.fork(parent, "re-purged-child", Some(before_erase), None).await
        .expect("a composed fork child is re-purged before its head is adopted");
    let forked = node.session(child).await.unwrap();
    assert_eq!(forked.docs(None).await.unwrap(), BTreeMap::from([(2, "kept".to_owned())]), "the erased row reads absent in the child");

    let outcomes = rtdb_erasure::Collector::over(&node.collection().erasure(node.storage()), time).run_erasures(parent.0).await.unwrap();
    let outcome = outcomes.values().next().expect("the erase has a ledger entry");
    assert!(outcome.reached.contains(&child.0), "the erase reaches the composed child: {outcome:?}");
    assert!(outcome.audit.as_ref().is_none_or(|audit| audit.passed()), "no file the child inherited holds the erased version: {outcome:?}");
    node.kill().await;
}

/// R60 P1 §4, D-a: a child's deadline state is the parent's at its cut, each holder judged at the birth's `u`: a fork at the same cut
/// after an owner change (a second split giving shard 2 part of home's share) takes the same slots as one born before it.
/// GUESSED: the cut of the first fork stays retained for the second, and a second split may name receiver 2 with three shards.
#[tokio::test(flavor = "multi_thread")]
async fn an_owner_change_after_the_birth_changes_no_child_s_deadlines_at_the_same_cut() {
    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let (db, _handle, armed) = two_shards_with_duties(&node).await;
    let cut = node.head_evidence(db).await.unwrap().position;
    let (before, _) = node.fork(db, "before-the-change", Some(cut), None).await.unwrap();

    let moved = node.acts().split_shards(db, ShardSplit {
        giver: 0, receiver: 2, places: vec![PrefixRange { start: 0x4000_0000, end: Some(0x8000_0000) }], node: None, shards: 3,
    }).await.unwrap();
    assert!(matches!(moved, LifecycleOutcome::ShardSplit { receiver: 2, .. }));
    let (after, _) = node.fork(db, "after-the-change", Some(cut), None).await.unwrap();

    let (first, second) = (ordinary_slots(&node, before).await, ordinary_slots(&node, after).await);
    assert_eq!(first.len(), armed.len());
    assert_eq!(first, second, "the owner change after the cut changes no slot a child at that cut holds");
    node.kill().await;
}

/// R60 P1 §4 seam D, end to end through the cell (UNRUN; GUESSED fixtures: the surviving shard's database lies on keepers the two
/// stopped ones are not, so it keeps its quorum; the maintenance flush publishes home's root of roots listing shard 1's root and
/// checkpoints it): home's keepers are lost and the database declared lost, which births its successor D′ through `Seats::birth` of a
/// `LossSuccessor`. D′ composes its deadline state at `C` from home's checkpoint and the survivor's root its transient seat flushed:
/// a deadline armed on the survivor's cells and one armed on home's are each held once, armed with the event of their arming, the
/// survivor's never doubled by the giver's stale copy and home's never lost with its keepers.
#[tokio::test(flavor = "multi_thread")]
async fn a_loss_successor_born_through_the_seats_holds_each_shares_deadline_once() {
    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let (db, _handle, armed) = two_shards_with_duties(&node).await;
    node.seats().held(db).expect("the database is awake here").maintenance().flush().await.unwrap();

    let lost: Vec<_> = segment_members(node.log(), db).await.unwrap().into_iter().take(2).collect();
    for keeper in &lost {
        cell.keepers().stop(*keeper);
    }
    let evidence = LossEvidence {
        keepers: lost.iter().map(|keeper| keeper.0).collect(),
        terminated: vec!["i-keeper-a".into(), "i-keeper-b".into()],
        statement: "both instances terminated by the operator".into(),
        confirmed: true,
    };
    let LifecycleOutcome::Lost { successor, .. } = node.declare_lost(db, "deadlines-per-share", Db(uuid::Uuid::new_v4()), evidence).await.unwrap()
        else { panic!("the declaration births D′") };

    let inherited = ordinary_slots(&node, successor).await;
    assert_eq!(inherited.len(), armed.len(), "one slot per armed row on D′, none doubled or lost with home: {inherited:?}");
    for (row, event) in &armed {
        assert!(matches!(inherited.get(row), Some(Some(Slot::Armed(slot))) if slot.event_id == *event),
            "{row:?} is held on D′ armed with the event of its arming, and has fired on none");
    }
    node.kill().await;
}
