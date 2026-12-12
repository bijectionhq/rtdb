//! Staged publication across the owners of a placed table (SHARD-v2 R37, R57 §7): parts staged at two owners publish as one
//! `Xact` decision whose shares settle each owner's staging root at the one grant; a settlement prepared over a root that moved
//! refuses the whole decision; a participant that never folded its share before it crashed folds it from home's mail.
//!
//! Unrun (no build in this lane). Guessed fixtures, marked where they are guesses: the in-memory packed page store as every
//! owner's staging ground, and the successor writer of a crashed participant opened at its own epoch.

use std::collections::BTreeMap;

use rtdb_fold_persisted::{cow_tree::PackedPageStore, history::StagingRoot};
use rtdb_tx::publication::{Part, PartCell, PartKey, PublicationId};
use rtdb_typed::submit as adapter;
use rtdb_value::labels::DecisionVisibility;
use rtdb_writer::publication::{Holding, StagingGround, manifest_across};

use super::{expiring::applied, placed::{class, defined, name_in, placed, put, written_at}, *};
use super::executor::first_xact;

/// Every owner's staging ground: one in-memory page store, which reads every owner's pages. Guessed fixture.
pub(super) fn ground() -> StagingGround {
    StagingGround { pages: Arc::new(PackedPageStore::default()), memory: MemoryBudget::new(1 << 22), limit: 1 << 24 }
}

/// Passive: the key custody of the writer's staging pages, kept as the writer's ground keeps it (SHARD-v2 R37, R57 §7): a
/// protected payload a root once named is claimed, and `retire_unheld_payloads` retires, once, each claimed key that no root of
/// the owners it is given names. Guessed fixture (unrun): claims are taken from the roots a test shows it, standing for the
/// writer's allocation of the payload at its Stage.
pub(super) struct Custody {
    pages: PackedPageStore,
    claimed: std::sync::Mutex<std::collections::BTreeSet<rtdb_value::object::PhysicalObjectName>>,
    retired: std::sync::Mutex<Vec<rtdb_value::object::PhysicalObjectName>>,
}

impl Custody {
    pub(super) fn new() -> Arc<Self> {
        Arc::new(Self { pages: PackedPageStore::default(), claimed: Default::default(), retired: Default::default() })
    }

    /// A ground over these pages.
    pub(super) fn ground(self: &Arc<Self>) -> StagingGround {
        StagingGround { pages: Arc::clone(self) as Arc<dyn rtdb_writer::publication::StagingPages>, memory: MemoryBudget::new(1 << 22), limit: 1 << 24 }
    }

    /// Claims every protected payload `root` names.
    pub(super) async fn claim(&self, root: &StagingRoot) -> std::collections::BTreeSet<rtdb_value::object::PhysicalObjectName> {
        let held = root.protected_payloads(&self.pages).await.unwrap();
        self.claimed.lock().unwrap().extend(held.iter().cloned());
        held
    }

    /// The keys retired so far, in order.
    pub(super) fn retired(&self) -> Vec<rtdb_value::object::PhysicalObjectName> { self.retired.lock().unwrap().clone() }
}

#[async_trait::async_trait]
impl rtdb_writer::publication::StagingPages for Custody {
    fn store(&self) -> &dyn rtdb_fold_persisted::cow_tree::AllocatedPageStore { &self.pages }

    async fn finish(&self) -> rtdb_value::error::Result<()> { Ok(()) }

    async fn staged_payload_retired(&self, page: &rtdb_format::cow_page::RootRef) -> rtdb_value::error::Result<bool> {
        Ok(self.retired.lock().unwrap().contains(&page.address))
    }

    async fn retire_unheld_payloads(&self, roots: &[StagingRoot]) -> rtdb_value::error::Result<()> {
        let mut held = std::collections::BTreeSet::new();
        for root in roots {
            held.extend(root.protected_payloads(&self.pages).await?);
        }
        let mut claimed = self.claimed.lock().unwrap();
        let unheld: Vec<_> = claimed.iter().filter(|name| !held.contains(*name)).cloned().collect();
        for name in unheld {
            claimed.remove(&name);
            self.retired.lock().unwrap().push(name);
        }
        Ok(())
    }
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
    writer.commit_staging_edit(edit.expect("a new part edits the root"), None).await.unwrap();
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
async fn stamped_publication_folds_at_each_owner_it_writes() {
    use rtdb_history::edep::{EdepCoverStamp, EdepEntry, SurvivorPrefix};

    let (_database, mut home, mut two) = defined().await;
    let (ground, id) = (ground(), publication(&home));
    let keys = two.head().snapshot().lineage_keys().clone();
    stage(&mut two, &ground, &id, &name_in(&keys, 0x80), b"r1", 1).await;
    stage(&mut home, &ground, &id, &name_in(&keys, 0xC0), b"r2", 2).await;

    let cover = EdepCoverStamp::from_client(
        0, &[EdepEntry { prefix: SurvivorPrefix::new(0x8000_0000, 1).unwrap(), version: 73 }], None,
    ).unwrap();
    let request = prepared(&ground, &id, &home, &two).await.with_edep_cover(Some(cover.clone())).unwrap();
    let receipt = home.run(&[ShardRequest::Plain(request)]).await.remove(0).unwrap();
    assert!(applied(receipt.adapter.as_ref().unwrap()));
    home.catch_up().await.unwrap();
    two.catch_up().await.unwrap();
    let cut = receipt.basis.version();
    for owner in [&home, &two] {
        assert_eq!(owner.head().meta.index().edep_cover_at(Version(cut.0 - 1)), None);
        assert_eq!(owner.head().meta.index().edep_cover_at(cut), Some(&cover));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r114_a_home_part_and_placed_publish_share_one_version_and_gate_an_idle_owner() {
    use crate::{Ask, GrantAsk, OwnerPort as _, is_stale};
    use rtdb_format::log_record::shard::{CopyKind, XactOutcome};

    let database = Database::new();
    database.home.place(vec![quarter(0x80)], ShardId(2), 1).await.unwrap();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let (mut home, mut two) = super::placed::defined_over(&database, None).await;
    let mut idle = database.writer(ShardId(1), 1).await;
    home.catch_up().await.unwrap();
    let (ground, id) = (ground(), publication(&home));
    let far = name_in(two.head().snapshot().lineage_keys(), 0x80);
    let record = adapter::GlobalRef::Named(b"custody/dispatch-epoch".to_vec());
    let edit = adapter::Mutation::SetGlobal { key: b"custody/dispatch-epoch".to_vec(), value_digest: [8; 32] };
    let part = Part::new(Vec::new(), vec![edit], None).unwrap();
    let address = PartKey { cell: PartCell::HOME, name: vec![1] };
    let root = home.head().meta.staging_root().clone();
    let (_, edit) = ground.directory().stage(&root, &id, address, None, part, ground.limit, None).await.unwrap();
    ground.pages.finish().await.unwrap();
    home.commit_staging_edit(edit.unwrap(), None).await.unwrap();
    stage(&mut two, &ground, &id, &far, b"r114", 2).await;

    let request = ShardRequest::Plain(prepared(&ground, &id, &home, &two).await);
    let receipt = run_r114(&database, &mut home, &request, &[ShardId(1), ShardId(2)]).await;
    assert!(applied(receipt.adapter.as_ref().unwrap()));
    let at = receipt.basis.version();
    assert_eq!(at.0, first_xact(&database));
    assert_eq!(home.head().meta.global_generation_at(&record, at), Some(at));
    assert_eq!(home.head().meta.staging_root(), &StagingRoot::EMPTY);

    let port = database.port(ShardId(1)).await;
    let before = idle.stream_through();
    let forwarded = port.forwarded(ShardId(1), before, Version(0)).await.unwrap();
    assert!(forwarded.frames.iter().any(|frame| matches!(frame.record,
        Record::Shard(ShardRecord::Copy { v, kind: CopyKind::Xact { .. } }) if v == at.0)));
    let ask = GrantAsk {
        adopt_place: None,
        shard: ShardId(1), epoch: 1, home_epoch: HOME_EPOCH, globals_through: Version(0), applied_through: before,
        asks: vec![Ask::of(request.transact(), Timestamp::MIN, false)], vector_seen: 0,
    };
    assert!(database.home.grant_for(ask, true).await.is_err_and(|error| is_stale(&error)));
    assert_eq!(idle.head().meta.global_generation_at(&record, at), None);
    idle.catch_up().await.unwrap();
    two.catch_up().await.unwrap();
    assert_eq!(idle.head().meta.global_generation_at(&record, at), Some(at));
    assert_eq!(two.head().meta.global_generation_at(&record, at), Some(at));
    assert_eq!(two.head().meta.global_generation_at(&record, Version(at.0 - 1)), None);
    assert!(written_at(&two, &far, b"r114").await);
    assert_eq!(two.head().meta.staging_root(), &StagingRoot::EMPTY);

    let (_, _, copy) = super::executor::cross_frames(&database).into_iter().find(|(owner, _, frame)| {
        *owner == 2 && matches!(frame, ShardRecord::Copy { v, kind: CopyKind::Xact { .. } } if *v == at.0)
    }).unwrap();
    let repeated = Version(two.stream_through().0 + 1);
    assert!(crate::owner::writer::stream_record(repeated, &Record::Shard(copy), &rtdb_history::Entry::default(),
        two.head(), ShardId(2)).unwrap().is_none());

    let replay = run_r114(&database, &mut home, &request, &[ShardId(1), ShardId(2)]).await;
    assert_eq!(replay.basis, receipt.basis);
    assert!(replay.replayed);
    assert_eq!(super::executor::cross_frames(&database).iter().filter(|(_, _, frame)| {
        matches!(frame, ShardRecord::Xact { outcome: XactOutcome::Commit, .. })
    }).count(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn named_global_stream_resumes_in_home_order_across_failover() {
    use rtdb_typed::submit::global_changes::Change;

    let (mut database, mut home, mut two) = defined().await;
    let (alpha, zeta) = (b"alpha".to_vec(), b"zeta".to_vec());
    let keys = std::collections::BTreeSet::from([alpha.clone(), zeta.clone()]);
    let reader = home.reader();
    let start = reader.named_global_changes(&keys, Version(0), None).await.unwrap();
    assert!(start.changes.is_empty());
    let copied = two.reader().named_global_changes(&keys, Version(0), None).await.unwrap_err();
    assert_eq!(copied.code, rtdb_writer::errors::INCOMPLETE);

    let set = |key| adapter::Mutation::SetGlobal { key, value_digest: [8; 32] };
    let request = super::expiring::typed(&home, 20, Vec::new(), vec![set(zeta.clone()), set(alpha.clone())]);
    let plain = home.run(&[request]).await.remove(0).unwrap();
    assert!(applied(plain.adapter.as_ref().unwrap()));
    let first = reader.named_global_changes(&keys, Version(0), Some(start.cursor)).await.unwrap();
    assert_eq!(first.changes, [
        Change { generation: plain.basis.version(), key: alpha.clone() },
        Change { generation: plain.basis.version(), key: zeta },
    ]);

    let (ground, id) = (ground(), publication(&home));
    let far = name_in(two.head().snapshot().lineage_keys(), 0x80);
    two.catch_up().await.unwrap();
    stage(&mut two, &ground, &id, &far, b"stream", 1).await;
    let tail = Part::new(Vec::new(), vec![set(alpha.clone())], None).unwrap();
    let request = prepared_with(&ground, &id, &home, &two, Some(&tail), DecisionVisibility::unrestricted()).await.unwrap();
    let published = run_r114(&database, &mut home, &ShardRequest::Plain(request), &[ShardId(2)]).await;
    assert!(applied(published.adapter.as_ref().unwrap()));
    two.catch_up().await.unwrap();

    let port = database.own_port(ShardId(2)).await;
    database.home = reseat_in_memory_home(&database.home, &database.log, DbHead::genesis([1; 16])).unwrap();
    port.follow(Arc::clone(&database.home)).await.unwrap();
    database.home.beacon().await.unwrap();
    let epoch = database.home.home_epoch();
    // Guessed fixture: the installed in-memory log still contains the entire Home prefix.
    let successor = ShardWriter::open(ShardWriterParts {
        home_epoch: epoch, ..super::topology::parts(&database, ShardId::HOME, epoch.0).await
    }).await.unwrap();
    let reader = successor.reader();
    let resumed = reader.named_global_changes(&keys, Version(0), Some(first.cursor)).await.unwrap();
    assert_eq!(resumed.cursor.incarnation, first.cursor.incarnation);
    assert_eq!(resumed.changes, [Change { generation: published.basis.version(), key: alpha }]);
    let again = reader.named_global_changes(&keys, Version(0), Some(resumed.cursor)).await.unwrap();
    assert!(again.changes.is_empty());
}

pub(super) async fn run_r114(
    database: &Database, home: &mut ShardWriter, request: &ShardRequest, owners: &[ShardId],
) -> Receipt {
    let mut pushed = database.home.pushed();
    let acknowledge = async {
        loop {
            for &owner in owners {
                database.home.ack_holds(owner).unwrap();
            }
            pushed.changed().await.unwrap();
        }
    };
    tokio::select! {
        mut replies = home.run(std::slice::from_ref(request)) => replies.remove(0).unwrap(),
        _ = acknowledge => unreachable!(),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r114_a_failed_generation_guard_leaves_globals_rows_and_staged_parts_untouched() {
    let (database, mut home, mut two) = defined().await;
    let (ground, id) = (ground(), publication(&home));
    let far = name_in(two.head().snapshot().lineage_keys(), 0x80);
    let definition = adapter::GlobalRef::Definition(placed());
    let generation = home.head().meta.global_generation_at(&definition, home.head().cut().basis.version()).unwrap();
    let incarnation = home.head().meta.fence_incarnation();
    let guarded = Part::new(
        vec![adapter::Guard::Global { record: definition, generation }],
        vec![put(&far, b"r114")],
        None,
    ).unwrap().with_expected_incarnation(Some(incarnation)).unwrap();
    let address = PartKey { cell: PartCell::at(cell_of(&two, &far, b"r114")), name: vec![1] };
    let (_, edit) = ground.directory().stage(two.head().meta.staging_root(), &id, address, None, guarded, ground.limit, None)
        .await.unwrap();
    ground.pages.finish().await.unwrap();
    two.commit_staging_edit(edit.unwrap(), None).await.unwrap();

    let key = b"custody/dispatch-epoch".to_vec();
    let record = adapter::GlobalRef::Named(key.clone());
    let tail = Part::new(
        vec![adapter::Guard::Global { record: record.clone(), generation: Version(999) }],
        vec![adapter::Mutation::SetGlobal { key, value_digest: [8; 32] }],
        None,
    ).unwrap().with_expected_incarnation(Some(incarnation)).unwrap();
    let request = prepared_with(&ground, &id, &home, &two, Some(&tail), DecisionVisibility::unrestricted()).await.unwrap();
    let receipt = run_r114(&database, &mut home, &ShardRequest::Plain(request), &[ShardId(2)]).await;
    let at = Version(first_xact(&database));
    assert_eq!(receipt.adapter, Some(adapter::Evidence::Unrecorded(adapter::Refusal::GlobalChangedAt { guard: 1 })));
    assert_eq!(database.home.xact_end(at).await.unwrap(), XactEnd::Refuse);
    two.catch_up().await.unwrap();
    assert_eq!(home.head().meta.global_generation_at(&record, at), None);
    assert_eq!(two.head().meta.global_generation_at(&record, at), None);
    assert!(!written_at(&two, &far, b"r114").await);
    assert_ne!(two.head().meta.staging_root(), &StagingRoot::EMPTY);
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

/// Stages, at its custodian `writer`, a protected part `name` putting the row `row` at `place` that carries `unit`, as the shard
/// runtime's Stage does (`Sharded::stage_part`, SHARD-v2 R37, R56 K3, K9): the unit attaches at its anchor, at the row's cell
/// and at the part's cell, in one `AnchorCommit::Stage`; then the part's decision fold set is captured at the custodian and
/// the part lands on its stream. Guessed fixture: the database and lineage marks are `None` and empty (no erase entry yet).
pub(super) async fn stage_protected(
    writer: &mut ShardWriter, ground: &StagingGround, id: &PublicationId, place: &[u8], row: &[u8], name: u8, unit: &[u8],
) -> rtdb_value::error::Result<()> {
    use rtdb_tx::anchors::{AnchorCommit, Attach};
    let cell = cell_of(writer, place, row);
    let key = PartKey { cell: PartCell::at(cell), name: vec![name] };
    let part = Part::new(Vec::new(), vec![super::placed::put_with(place, row, &[unit], None)], None).unwrap();
    let registrations: Vec<_> = part.validate_stage(writer.head().snapshot(), key.cell).unwrap().anchored_registrations().collect();
    let digest = rtdb_value::unit_digest::UnitAnchorKey::of(unit)?;
    let attaches: std::collections::BTreeSet<Attach> = registrations.iter().map(|(unit, cell)| Attach { unit: *unit, cell: *cell })
        .chain([Attach { unit: digest, cell: crate::placement::parts::part_anchor_cell(key.cell) }]).collect();
    writer.commit_anchors(AnchorCommit::Stage { attaches: attaches.into_iter().collect(), bindings: Default::default() }).await?;
    let placement = writer.head().meta.shard_placement().clone();
    let prepared = rtdb_writer::publication::PreparedStagePart::at_attach_grant(
        part, &placement, None, rtdb_fold_core::erasure::LedgerMark::empty(),
    )?;
    let root = writer.head().meta.staging_root().clone();
    let (_, edit) = ground.directory().stage(&root, id, key, None, prepared, ground.limit, None).await?;
    ground.pages.finish().await?;
    writer.commit_staging_edit(edit.expect("a new part edits the root"), None).await
}

/// SHARD-v2 R37, R56 K3, K9, X12: a protected part staged at each of two owners attaches its unit at the unit's anchor (home's)
/// with a marker at the owner of each part's cell, carries its decision fold set, and the two parts publish as one `Xact`,
/// whose decision attaches nothing more.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_protected_part_staged_at_two_owners_attaches_its_unit_and_publishes_atomically() {
    let (database, mut home, mut two) = defined().await;
    super::placed::register_units(&mut home, &mut two).await;
    let (ground, id) = (ground(), publication(&home));
    let keys = two.head().snapshot().lineage_keys().clone();
    let (far, near) = (name_in(&keys, 0x80), name_in(&keys, 0xC0));
    let unit = super::placed::unit_anchored_at(&two, ShardId::HOME);
    let digest = rtdb_value::unit_digest::UnitDigest::of(&unit).0;
    stage_protected(&mut two, &ground, &id, &far, b"r1", 1, &unit).await.unwrap();
    home.catch_up().await.unwrap();
    stage_protected(&mut home, &ground, &id, &near, b"r2", 2, &unit).await.unwrap();
    two.catch_up().await.unwrap();

    let (far_place, near_place) = (rtdb_tx::typed::placer::place_in(&keys, &class(), &far), rtdb_tx::typed::placer::place_in(&keys, &class(), &near));
    let anchor = home.head().meta.shard_placement().unit_scopes().anchor(&rtdb_value::unit_digest::UnitAnchorKey::of(&unit).unwrap()).cloned().expect("the unit's anchor is home's");
    assert!(anchor.places.contains(&far_place) && anchor.places.contains(&near_place), "both parts' places are registered");
    assert!(two.head().meta.shard_placement().unit_scopes().is_marked(&digest, far_place), "shard 2 holds the marker of its part");
    let held = ground.directory().held_part(two.head().meta.staging_root(), &id, &PartKey {
        cell: PartCell::at(cell_of(&two, &far, b"r1")), name: vec![1],
    }).await.unwrap().expect("shard 2 holds its part");
    assert!(held.decision_fold_set.is_some(), "a protected part persists its decision fold set");

    let before = super::executor::cross_frames(&database).len();
    let request = prepared(&ground, &id, &home, &two).await;
    let receipt = home.run(&[ShardRequest::Plain(request)]).await.remove(0).expect("the publication commits");
    assert!(applied(receipt.adapter.as_ref().unwrap()));
    assert_eq!(database.home.xact_end(Version(receipt.basis.position())).await.unwrap(), XactEnd::Commit);
    assert!(super::executor::cross_frames(&database).len() > before);
    home.catch_up().await.unwrap();
    two.catch_up().await.unwrap();
    assert!(written_at(&two, &far, b"r1").await && written_at(&home, &near, b"r2").await, "both parts installed at one grant");
    assert_eq!(home.head().meta.staging_root(), &StagingRoot::EMPTY);
    assert_eq!(two.head().meta.staging_root(), &StagingRoot::EMPTY);
    assert_eq!(home.head().meta.shard_placement().unit_scopes().anchor(&rtdb_value::unit_digest::UnitAnchorKey::of(&unit).unwrap()).cloned(), Some(anchor), "the Publish attached nothing more");
}

/// SHARD-v2 R56 K9, K10: a unit an erase closes after its part was staged refuses that part's Publish `Erased` at the owner's
/// `v − 1` (the closing copy is one the part's fold set misses), and every owner keeps its root; a new Stage carrying the unit is
/// refused at its attach.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn k9_a_part_whose_unit_closed_after_staging_is_refused_at_publish() {
    let (_database, mut home, mut two) = defined().await;
    super::placed::register_units(&mut home, &mut two).await;
    let (ground, id) = (ground(), publication(&home));
    let keys = two.head().snapshot().lineage_keys().clone();
    let (far, near) = (name_in(&keys, 0x80), name_in(&keys, 0xC0));
    let unit = super::placed::unit_anchored_at(&two, ShardId::HOME);
    let digest = rtdb_value::unit_digest::UnitDigest::of(&unit).0;
    stage_protected(&mut two, &ground, &id, &far, b"r1", 1, &unit).await.unwrap();
    stage(&mut home, &ground, &id, &near, b"r2", 2).await;
    home.catch_up().await.unwrap();

    // The scoped erase holds shard 2, which holds the part's registered place, and closes the unit there.
    let erase = super::expiring::typed(&home, 3, Vec::new(), vec![adapter::Mutation::Erase(adapter::EraseUnits {
        units: [unit.clone()].into(), permit: [1; 32], hold: None,
    })]);
    assert!(applied(&super::expiring::judged(&mut home, erase).await), "the scoped erase commits");
    two.catch_up().await.unwrap();
    assert!(two.head().meta.shard_placement().is_unit_erased(&digest), "the custodian folded the closure");
    let (held_two, held_home) = (two.head().meta.staging_root().clone(), home.head().meta.staging_root().clone());

    let request = prepared(&ground, &id, &home, &two).await;
    let error = home.run(&[ShardRequest::Plain(request)]).await.remove(0).unwrap_err();
    assert_eq!(error.erased_unit(), Some(digest.as_slice()), "the install is refused as the unit's erasure");
    home.catch_up().await.unwrap();
    two.catch_up().await.unwrap();
    assert!(!written_at(&two, &far, b"r1").await && !written_at(&home, &near, b"r2").await, "no owner installs anything");
    assert_eq!((two.head().meta.staging_root(), home.head().meta.staging_root()), (&held_two, &held_home));

    let refused = stage_protected(&mut two, &ground, &id, &far, b"r3", 3, &unit).await.unwrap_err();
    assert_eq!(refused.erased_unit(), Some(digest.as_slice()), "a closed unit attaches to no new place");
}

/// SHARD-v2 §5.1 K1, K4-K6 (R56), R37: a Publish whose terminal part erases the unit `U` by unit is one scoped erase `Xact`: its
/// parts at both owners install at the one grant with the erase, the `Xact` carries `scoped` naming `U`, every owner folds `U`'s
/// closure there, and another publication's part carrying `U` is discarded in its owner's settlement at that same grant.
/// Guessed fixtures: the terminal erase op (permit as the k1_k6 fixture's), and the two writers' peers from the `placed` fixture.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_publish_carrying_a_scoped_erase_installs_its_parts_closes_the_unit_and_discards_its_staged_parts_at_one_grant() {
    let (database, mut home, mut two) = defined().await;
    super::placed::register_units(&mut home, &mut two).await;
    let (ground, id) = (ground(), publication(&home));
    let other = PublicationId { key: vec![8; 16], ..id.clone() };
    let keys = two.head().snapshot().lineage_keys().clone();
    let (far, near) = (name_in(&keys, 0x80), name_in(&keys, 0xC0));
    let unit = super::placed::unit_anchored_at(&two, ShardId::HOME);
    let digest = rtdb_value::unit_digest::UnitDigest::of(&unit).0;
    // Another publication's part carries the unit at shard 2; this publication's parts carry none.
    stage_protected(&mut two, &ground, &other, &far, b"r9", 9, &unit).await.unwrap();
    stage(&mut two, &ground, &id, &far, b"r1", 1).await;
    home.catch_up().await.unwrap();
    stage(&mut home, &ground, &id, &near, b"r2", 2).await;
    two.catch_up().await.unwrap();

    let held = holdings(&ground, &id, &[(ShardId::HOME, &home), (ShardId(2), &two)]).await;
    let manifest = manifest_across(&held).unwrap().expect("both owners hold parts");
    let erase = adapter::Mutation::Erase(adapter::EraseUnits { units: [unit.clone()].into(), permit: [1; 32], hold: None });
    let tail = Part::new(Vec::new(), vec![erase], None).unwrap();
    let request = ground.directory().prepare_publish_across(
        &held, &id, manifest, Some(&tail), None, DecisionVisibility::unrestricted(), home.head().snapshot(),
    ).await.unwrap();
    assert_eq!(crate::staging::scoped_erase_units(&request), vec![digest]);
    let settlements = request.owner_settlements().unwrap();
    assert!(settlements[&ShardId(2)].edit.next.charged_bytes() < held[&ShardId(2)].root.charged_bytes(),
        "shard 2's settlement releases its part and discards the other publication's");

    let receipt = home.run(&[ShardRequest::Plain(request)]).await.remove(0).expect("the Publish and its erase commit");
    assert!(applied(receipt.adapter.as_ref().unwrap()));
    assert!(super::executor::cross_frames(&database).iter().any(|(_, _, record)| matches!(record,
        ShardRecord::Xact { outcome: rtdb_format::log_record::shard::XactOutcome::Commit, scoped: Some(scope), .. }
            if scope.digests().eq([digest]))), "one scoped Xact carries the Publish and its erase");
    assert!(database.home.uncommitted_globals().is_empty(), "the erase gates no grant");
    home.catch_up().await.unwrap();
    two.catch_up().await.unwrap();
    assert!(written_at(&two, &far, b"r1").await && written_at(&home, &near, b"r2").await, "both parts installed at the grant");
    assert!(two.head().meta.shard_placement().is_unit_erased(&digest), "shard 2 folded the closure with its share");
    assert_eq!(two.head().meta.staging_root(), &StagingRoot::EMPTY, "the other publication's part carrying the unit is discarded");
    assert_eq!(home.head().meta.staging_root(), &StagingRoot::EMPTY);
}

/// SHARD-v2 §5.1 K6 (R56), a plain scoped erase that is not a Publish: after the erase's copies fold, the removal prepared on the
/// staging ground discards every staged part that carries the closed unit at each owner that holds one, leaves a part of
/// another unit, and run again over the result edits nothing (a replayed copy is a no-op). Key retirement
/// (`Sharded::discard_closed_staged` then `retire_unheld`) runs over the page store's custody records, which this in-memory
/// ground does not keep; `retire_unheld_payloads` is covered in `multi::writer::tests`. Unrun; guessed fixtures: the two-shard
/// `placed` fixture, scoped from its `Place`, and the staged parts of the protected-stage test.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn k6_a_plain_scoped_erase_discards_every_staged_part_carrying_the_unit_at_each_owner_and_a_replay_is_a_no_op() {
    let (database, mut home, mut two) = defined().await;
    super::placed::register_units(&mut home, &mut two).await;
    let ground = ground();
    let (id, other) = (publication(&home), PublicationId { key: vec![8; 16], ..publication(&home) });
    let keys = two.head().snapshot().lineage_keys().clone();
    let (far, near) = (name_in(&keys, 0x80), name_in(&keys, 0xC0));
    let unit = super::placed::unit_anchored_at(&two, ShardId::HOME);
    let kept = (0u32..).map(|number| format!("kept-unit-{number}").into_bytes()).find(|candidate| candidate != &unit).unwrap();
    let digest = rtdb_value::unit_digest::UnitDigest::of(&unit);
    // Another publication's parts carry the unit at both owners; the publication `id` carries another unit at shard 2.
    stage_protected(&mut two, &ground, &other, &far, b"r9", 9, &unit).await.unwrap();
    stage_protected(&mut home, &ground, &other, &near, b"r8", 8, &unit).await.unwrap();
    stage_protected(&mut two, &ground, &id, &far, b"r7", 7, &kept).await.unwrap();
    let before = two.head().meta.staging_root().charged_bytes();

    let erase = super::expiring::typed(&home, 3, Vec::new(), vec![adapter::Mutation::Erase(adapter::EraseUnits {
        units: [unit.clone()].into(), permit: [1; 32], hold: None,
    })]);
    assert!(applied(&super::expiring::judged(&mut home, erase).await), "the plain scoped erase commits");
    assert!(super::executor::cross_frames(&database).iter().any(|(_, _, record)| matches!(record,
        ShardRecord::Xact { outcome: rtdb_format::log_record::shard::XactOutcome::Commit, scoped: Some(scope), .. }
            if scope.digests().eq([digest.0]))));
    home.catch_up().await.unwrap();
    two.catch_up().await.unwrap();
    assert!(two.head().meta.shard_placement().is_unit_erased(&digest.0), "the copy folded the closure");

    let closed = std::collections::BTreeSet::from([digest]);
    let heads = BTreeMap::from([(ShardId::HOME, home.head().clone()), (ShardId(2), two.head().clone())]);
    let edits = crate::staging::discard_closed_edits(&ground, &heads, &closed).await.unwrap();
    assert_eq!(edits.iter().map(|(shard, _)| *shard).collect::<Vec<_>>(), vec![ShardId::HOME, ShardId(2)], "each owner holds a part");
    ground.pages.finish().await.unwrap();
    for (shard, edit) in edits {
        let writer = if shard == ShardId::HOME { &mut home } else { &mut two };
        writer.commit_staging_edit(edit, None).await.unwrap();
    }
    assert_eq!(home.head().meta.staging_root(), &StagingRoot::EMPTY, "home's part carrying the unit is discarded");
    assert!(two.head().meta.staging_root().charged_bytes() < before, "shard 2's part carrying the unit is discarded");
    assert_ne!(two.head().meta.staging_root(), &StagingRoot::EMPTY, "its part of another unit stays");

    let heads = BTreeMap::from([(ShardId::HOME, home.head().clone()), (ShardId(2), two.head().clone())]);
    assert!(crate::staging::discard_closed_edits(&ground, &heads, &closed).await.unwrap().is_empty(), "a replay edits nothing");
}

/// Stages `ops` as the part `name` at the cell of the row `row` at `place`, at its owner `writer`, ordered on its stream.
async fn stage_ops(
    writer: &mut ShardWriter, ground: &StagingGround, id: &PublicationId, place: &[u8], row: &[u8], name: u8, ops: Vec<adapter::Mutation>,
) {
    let key = PartKey { cell: PartCell::at(cell_of(writer, place, row)), name: vec![name] };
    let part = Part::new(Vec::new(), ops, None).unwrap();
    let root = writer.head().meta.staging_root().clone();
    let (_, edit) = ground.directory().stage(&root, id, key, None, part, ground.limit, None).await.unwrap();
    ground.pages.finish().await.unwrap();
    writer.commit_staging_edit(edit.expect("a new part edits the root"), None).await.unwrap();
}

/// The publication of what `home` and `two` hold with the terminal `tail`, prepared across both under `visibility`.
async fn prepared_with(
    ground: &StagingGround, id: &PublicationId, home: &ShardWriter, two: &ShardWriter, tail: Option<&Part>, visibility: DecisionVisibility,
) -> rtdb_value::error::Result<GuardedWrite> {
    let held = holdings(ground, id, &[(ShardId::HOME, home), (ShardId(2), two)]).await;
    let manifest = manifest_across(&held).unwrap().expect("an owner holds a part");
    ground.directory().prepare_publish_across(&held, id, manifest, tail, None, visibility, home.head().snapshot()).await
}

const REACTING: u128 = 0x73;

fn reaction(edit: rtdb_typed::submit::reaction::ReactionMutation) -> adapter::Mutation { adapter::Mutation::Reaction(edit) }

/// The enrollment of every row of the placed table under `REACTING`.
fn enroll() -> adapter::Mutation {
    let interest = rtdb_typed::submit::reaction::ReactionInterest::new(uuid::Uuid::from_u128(REACTING), placed(), None, None).unwrap();
    reaction(rtdb_typed::submit::reaction::ReactionMutation::Enroll(interest))
}

/// SHARD-v2 R73, R37, R57 §7: a part staged at shard 2 carrying an enrollment publishes as one reaction `Xact` over every custody
/// owner, its manifest settled in it: home, which holds no part, enrolls in its share, and every custody root holds the enrollment
/// from the one version. GUESSED: an enrollment's starting version is the `Xact`'s, at the coordinator's own share and at the
/// participant's copy alike.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_staged_enrollment_publishes_as_one_xact_that_enrolls_at_every_custody_owner() {
    let (database, mut home, mut two) = defined().await;
    let (ground, id) = (ground(), publication(&home));
    let keys = two.head().snapshot().lineage_keys().clone();
    let far = name_in(&keys, 0x80);
    stage_ops(&mut two, &ground, &id, &far, b"r1", 1, vec![put(&far, b"r1"), enroll()]).await;

    let request = prepared_with(&ground, &id, &home, &two, None, DecisionVisibility::unrestricted()).await
        .expect("a staged reaction edit is admitted at Publish under unrestricted read authority");
    let receipt = home.run(&[ShardRequest::Plain(request)]).await.remove(0).expect("the publication commits");
    assert!(applied(receipt.adapter.as_ref().unwrap()));
    let v = first_xact(&database);
    assert_eq!(receipt.basis.position(), v, "one Xact decides the parts and the reaction edit");
    assert_eq!(database.home.xact_end(Version(v)).await.unwrap(), XactEnd::Commit);

    home.catch_up().await.unwrap();
    two.catch_up().await.unwrap();
    let interest = uuid::Uuid::from_u128(REACTING);
    for (owner, enrolled) in [
        ("home", database.log.reaction_enrollment_set()),
        ("shard 2", database.databases.reaction_enrollments(shard_database(ShardId(2)))),
    ] {
        assert_eq!(enrolled.iter().map(|entry| (entry.interest.id, entry.enrolled_at)).collect::<Vec<_>>(), vec![(interest, Version(v))],
            "{owner}'s custody root holds the enrollment from the Xact's version");
    }
    assert!(written_at(&two, &far, b"r1").await, "the part's row landed at the same grant");
    assert_eq!(two.head().meta.staging_root(), &StagingRoot::EMPTY, "shard 2 released its part in its share");
}

/// SHARD-v2 R73, R37: a Publish whose terminal advances a cursor guards it at the coordinator and covers it at every copy, as an
/// inline Submit's advance does: a stale event refuses the whole publication and settles nothing; the exact fired event consumes
/// the coordinator's custody slot with the parts at one grant. GUESSED: home's place `0xC0` lies at home, whose put arms home's
/// custody slot; the in-memory fire stands for the pool's due runner.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_publish_whose_terminal_advances_a_cursor_guards_it_and_covers_it_as_inline_submit() {
    use rtdb_fold_persisted::row_deadlines::enrollments::ReactionEnrollment;
    use rtdb_typed::submit::reaction::{ReactionAddress, ReactionInterest, ReactionMutation};

    let (database, mut home, mut two) = defined().await;
    let (ground, id) = (ground(), publication(&home));
    let keys = two.head().snapshot().lineage_keys().clone();
    let (far, near) = (name_in(&keys, 0x80), name_in(&keys, 0xC0));
    let interest = uuid::Uuid::from_u128(REACTING);
    let enrollment = ReactionEnrollment {
        principal: id.principal, interest: ReactionInterest::new(interest, placed(), None, None).unwrap(), enrolled_at: Version(0),
    };
    database.log.adopt_reaction_enrollments(vec![enrollment.clone()]).await.unwrap();
    database.own_port(ShardId(2)).await.adopt_reaction_enrollments(vec![enrollment]).await.unwrap();
    let wrote = super::expiring::typed(&home, 2, Vec::new(), vec![put(&near, b"r2")]);
    assert!(applied(&super::expiring::judged(&mut home, wrote).await));
    let observed = Version(home.head().cut().basis.position());
    let custody = ReactionAddress::new(placed().table_ref(), &near, interest).unwrap();
    let event = database.log.fire_armed_reaction(custody.row(), Timestamp(1)).expect("home's custody slot was armed by its own put");
    let advance = |event| Part::new(Vec::new(), vec![reaction(ReactionMutation::Advance {
        interest, place: near.clone(), event, through: observed,
    })], None).unwrap();

    stage(&mut two, &ground, &id, &far, b"r1", 1).await;
    let staged = two.head().meta.staging_root().clone();
    let slots = database.log.reaction_slots();
    let stale = prepared_with(&ground, &id, &home, &two, Some(&advance(uuid::Uuid::from_u128(0xdead))), DecisionVisibility::unrestricted())
        .await.unwrap();
    assert!(home.run(&[ShardRequest::Plain(stale)]).await.remove(0).is_err(), "a stale cursor guard refuses the publication");
    home.catch_up().await.unwrap();
    two.catch_up().await.unwrap();
    assert_eq!(two.head().meta.staging_root(), &staged, "the refused publication settled no part");
    assert_eq!(database.log.reaction_slots(), slots, "nor any custody slot");

    let request = prepared_with(&ground, &id, &home, &two, Some(&advance(event)), DecisionVisibility::unrestricted()).await.unwrap();
    let receipt = home.run(&[ShardRequest::Plain(request)]).await.remove(0).expect("the exact fired event advances the cursor");
    assert!(applied(receipt.adapter.as_ref().unwrap()));
    home.catch_up().await.unwrap();
    two.catch_up().await.unwrap();
    assert!(!database.log.reaction_slots().contains_key(custody.row()), "the guarded firing was consumed through the observed change");
    assert!(database.databases.reaction_slots(shard_database(ShardId(2))).is_empty(), "shard 2's copy covered a cursor it holds no slot of");
    assert_eq!(two.head().meta.staging_root(), &StagingRoot::EMPTY, "the part settled at the same grant");
}

/// SHARD-v2 R73, R37: a publication carrying reaction edits is admitted only under unrestricted database read authority, as an
/// inline Submit's are; refused before any owner is held, it settles nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_publication_carrying_reaction_edits_is_refused_without_unrestricted_read_authority() {
    let (_database, home, mut two) = defined().await;
    let (ground, id) = (ground(), publication(&home));
    let keys = two.head().snapshot().lineage_keys().clone();
    let far = name_in(&keys, 0x80);
    stage_ops(&mut two, &ground, &id, &far, b"r1", 1, vec![put(&far, b"r1"), enroll()]).await;
    let restricted = rtdb_value::labels::ReaderScope::PublicOnly.for_decision();
    let refused = prepared_with(&ground, &id, &home, &two, None, restricted).await.unwrap_err();
    assert!(refused.is(&rtdb_value::error::Kind::Forbidden(rtdb_value::error::ForbiddenKind::PermissionDenied)), "{refused:?}");
    assert_ne!(two.head().meta.staging_root(), &StagingRoot::EMPTY, "the part stays staged");
}
