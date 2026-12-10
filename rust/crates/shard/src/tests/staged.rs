//! Staged publication across the owners of a placed table (SHARD-v2 R37, R57 §7): parts staged at two owners publish as one
//! `Xact` decision whose shares settle each owner's staging root at the one grant; a settlement prepared over a root that moved
//! refuses the whole decision; a participant that never folded its share before it crashed folds it from home's mail.
//!
//! Unrun (no build in this lane). Guessed fixtures, marked where they are guesses: the in-memory packed page store as every
//! owner's staging ground, and the successor writer of a crashed participant opened at its own epoch.

use std::collections::BTreeMap;

use rtdb_fold_persisted::{cow_tree::PackedPageStore, history::StagingRoot};
use rtdb_tx::publication::{Part, PartCell, PartKey, PublicationId};
use rtdb_value::labels::DecisionVisibility;
use rtdb_writer::publication::{Holding, StagingGround, manifest_across};

use super::{expiring::applied, placed::{class, defined, name_in, placed, put, written_at}, *};
use super::executor::first_xact;

/// Every owner's staging ground: one in-memory page store, which reads every owner's pages. Guessed fixture.
pub(super) fn ground() -> StagingGround {
    StagingGround { pages: Arc::new(PackedPageStore::default()), memory: MemoryBudget::new(1 << 22), limit: 1 << 24 }
}

pub(super) fn publication(writer: &ShardWriter) -> PublicationId {
    let database = rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(writer.head().cut().basis.database_id()));
    PublicationId { database, principal: [4; 32], key: vec![9; 16] }
}

/// The cell the row `id` at the logical place `place` of the placed table lies at.
pub(super) fn cell_of(writer: &ShardWriter, place: &[u8], id: &[u8]) -> rtdb_value::cell::Cell {
    let keys = writer.head().snapshot().lineage_keys();
    let at = rtdb_tx::typed::placer::place_in(keys, &class(), place);
    rtdb_tx::typed::placer::cell_in(keys, &placed().table_ref(), at, &rtdb_value::place::row_key(place, id))
}

/// Stages a put of `id` at `place` as the part `name` at its owner `writer`, ordered on its stream.
pub(super) async fn stage(writer: &mut ShardWriter, ground: &StagingGround, id: &PublicationId, place: &[u8], row: &[u8], name: u8) {
    let key = PartKey { cell: PartCell::at(cell_of(writer, place, row)), name: vec![name] };
    let part = Part::new(Vec::new(), vec![put(place, row)], None).unwrap();
    let root = writer.head().meta.staging_root().clone();
    let (_, edit) = ground.directory().stage(&root, id, key, None, part, ground.limit, None).await.unwrap();
    ground.pages.finish().await.unwrap();
    writer.commit_staging_edit(edit.expect("a new part edits the root")).await.unwrap();
}

pub(super) async fn holdings(ground: &StagingGround, id: &PublicationId, owners: &[(ShardId, &ShardWriter)]) -> BTreeMap<ShardId, Holding> {
    let mut held = BTreeMap::new();
    for (shard, writer) in owners {
        held.insert(*shard, ground.directory().holding(writer.head().meta.staging_root(), id).await.unwrap());
    }
    held
}

/// The publication of what `home` and `two` hold, prepared across both, anchored at home, which coordinates it.
pub(super) async fn prepared(ground: &StagingGround, id: &PublicationId, home: &ShardWriter, two: &ShardWriter) -> GuardedWrite {
    let held = holdings(ground, id, &[(ShardId::HOME, home), (ShardId(2), two)]).await;
    let manifest = manifest_across(&held).unwrap().expect("both owners hold parts");
    let request = ground.directory().prepare_publish_across(
        &held, id, manifest, None, None, DecisionVisibility::unrestricted(), home.head().snapshot(),
    ).await.unwrap();
    assert!(request.anchor.is_home(), "a publication's receipt lies at home");
    request
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn parts_staged_at_two_owners_publish_atomically_and_each_owner_settles_its_own_root() {
    let (database, mut home, mut two) = defined().await;
    let (ground, id) = (ground(), publication(&home));
    let keys = two.head().snapshot().lineage_keys().clone();
    let (far, near) = (name_in(&keys, 0x80), name_in(&keys, 0xC0));
    stage(&mut two, &ground, &id, &far, b"r1", 1).await;
    stage(&mut home, &ground, &id, &near, b"r2", 2).await;
    assert!(two.head().meta.staging_root().charged_bytes() > 0 && home.head().meta.staging_root().charged_bytes() > 0);

    let request = prepared(&ground, &id, &home, &two).await;
    assert_eq!(request.owner_settlements().unwrap().len(), 2, "each owner settles what it holds");
    let receipt = home.run(&[ShardRequest::Plain(request)]).await.remove(0).expect("the publication commits");
    assert!(applied(receipt.adapter.as_ref().unwrap()));
    let v = first_xact(&database);
    assert_eq!(receipt.basis.position(), v, "one Xact decides every owner's parts");
    assert_eq!(database.home.xact_end(Version(v)).await.unwrap(), XactEnd::Commit);

    home.catch_up().await.unwrap();
    two.catch_up().await.unwrap();
    assert!(written_at(&two, &far, b"r1").await && written_at(&home, &near, b"r2").await, "every part installed at the one grant");
    assert_eq!(home.head().meta.staging_root(), &StagingRoot::EMPTY, "home released its part in its share");
    assert_eq!(two.head().meta.staging_root(), &StagingRoot::EMPTY, "shard 2 released its part in its share");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_settlement_prepared_over_a_root_that_moved_refuses_the_whole_publication_on_every_owner() {
    let (database, mut home, mut two) = defined().await;
    let (ground, id) = (ground(), publication(&home));
    let keys = two.head().snapshot().lineage_keys().clone();
    let (far, near) = (name_in(&keys, 0x80), name_in(&keys, 0xC0));
    stage(&mut two, &ground, &id, &far, b"r1", 1).await;
    stage(&mut home, &ground, &id, &near, b"r2", 2).await;
    let stale = prepared(&ground, &id, &home, &two).await;
    // Shard 2's root moves after the preparation: another part lands there.
    stage(&mut two, &ground, &id, &far, b"r3", 3).await;
    let held = two.head().meta.staging_root().clone();

    let error = home.run(&[ShardRequest::Plain(stale)]).await.remove(0).unwrap_err();
    assert_eq!(error.code, rtdb_writer::errors::STAGING_ROOT_MOVED);
    let v = first_xact(&database);
    assert_eq!(database.home.xact_end(Version(v)).await.unwrap(), XactEnd::Refuse, "no owner installs anything");
    home.catch_up().await.unwrap();
    two.catch_up().await.unwrap();
    assert!(!written_at(&two, &far, b"r1").await && !written_at(&home, &near, b"r2").await);
    assert_eq!(two.head().meta.staging_root(), &held, "shard 2 keeps every part it holds");
    assert!(home.head().meta.staging_root().charged_bytes() > 0, "home keeps its part");

    // Prepared again over the roots the owners hold now, the publication of all three parts commits.
    let request = prepared(&ground, &id, &home, &two).await;
    assert!(home.run(&[ShardRequest::Plain(request)]).await.remove(0).is_ok());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_participant_that_crashed_before_folding_its_share_settles_from_home_s_mail() {
    let (database, mut home, mut two) = defined().await;
    let (ground, id) = (ground(), publication(&home));
    let keys = two.head().snapshot().lineage_keys().clone();
    let (far, near) = (name_in(&keys, 0x80), name_in(&keys, 0xC0));
    stage(&mut two, &ground, &id, &far, b"r1", 1).await;
    stage(&mut home, &ground, &id, &near, b"r2", 2).await;
    let request = prepared(&ground, &id, &home, &two).await;
    assert!(home.run(&[ShardRequest::Plain(request)]).await.remove(0).is_ok());
    // Shard 2 crashes before it folds its copy: its successor replays the stream and the copy home owes it. Guessed fixture:
    // the successor opens at the same epoch over the same database.
    drop(two);
    let registry = Arc::new(super::executor::Registry::default());
    let mut successor = database.writer(ShardId(2), 1).await;
    registry.join(&mut successor);
    successor.catch_up().await.unwrap();
    assert!(written_at(&successor, &far, b"r1").await, "the share's row is installed");
    assert_eq!(successor.head().meta.staging_root(), &StagingRoot::EMPTY, "the share's settlement is installed with it");
}
