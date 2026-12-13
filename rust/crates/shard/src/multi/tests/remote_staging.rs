//! Staged publication at an owner seated on another node (SHARD-v2 R37, R57 §7), over the loopback seam of
//! [`remote`](super::remote): home builds each Stage and Abandon edit on its own ground from the owner's head and posts it to the
//! owner's seat ([`Home::post_staging`]); the seat pulls it (`StagingWork`), appends it to its own stream and acknowledges it
//! (`StagingDone`), and delivery is idempotent by edit.
//!
//! Unrun (no build in this lane). Guessed fixtures, marked GUESS: the in-memory packed page store as the staging ground, the
//! part's place named in shard 2's quarter, a seat that is a writer over the loopback's own-log port with the in-process registry
//! as its peers, and `Resending` over `LossyHome` as the seam (as `remote_topology` has it).

use crate::HeadPlacement as _;
use std::collections::BTreeMap;

use rtdb_fold_persisted::history::{StagingRoot, StagingRootEdit};
use rtdb_tx::publication::{Part, PartCell, PartKey, PublicationId};
use rtdb_value::timestamp::Timestamp;
use rtdb_writer::publication::{StagingGround, manifest_across};

use super::executor::first_xact;
use super::expiring::applied;
use super::placed::{defined_over, name_in, put, written_at};
use super::remote_topology::{HOME_DATABASE, Loopback};
use super::staged::{cell_of, ground, prepared, publication, stage};
use super::*;
use crate::multi::remote::seated::deliver_staging;
use crate::{HomeSide, prepare_own};

const SEAT: ShardId = ShardId(2);

/// Shard 2, which owns the quarter from `0x80`, seated on node B, its database prepared and its node's port over the seam.
struct Seated {
    loopback: Loopback,
    side: Arc<dyn HomeSide>,
    port: Arc<OwnLogPort>,
}

async fn seated() -> Seated {
    let loopback = Loopback::new();
    let home = &loopback.database.home;
    home.place_seated(vec![quarter(0x80)], SEAT, 1, "node-b".to_owned()).await.unwrap();
    prepare_own(home, SEAT, &*loopback.shards(), HOME_DATABASE, 16).await.unwrap();
    let side = loopback.side(home);
    let port = loopback.node_of(2, Arc::clone(&side)).await;
    Seated { loopback, side, port }
}

/// The edit home builds for the seat's owner over the owner's durable head: it stages `row` at `place` as the part `name`, on
/// home's ground. Nothing is appended to the owner's stream.
async fn stage_edit(seat: &ShardWriter, ground: &StagingGround, id: &PublicationId, place: &[u8], row: &[u8], name: u8) -> StagingRootEdit {
    let key = PartKey { cell: PartCell::at(cell_of(seat, place, row)), name: vec![name] };
    let part = Part::new(Vec::new(), vec![put(place, row)], None).unwrap();
    let root = seat.head().meta.staging_root().clone();
    let (_, edit) = ground.directory().stage(&root, id, key, None, part, ground.limit, None).await.unwrap();
    ground.pages.finish().await.unwrap();
    edit.expect("a new part edits the root")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stage_at_an_owner_seated_elsewhere_is_pulled_appended_and_acknowledged_by_its_seat() {
    let Seated { loopback, side, port } = seated().await;
    let home = Arc::clone(&loopback.database.home);
    let mut seat = loopback.database.writer_on(SEAT, 1, Arc::clone(&port) as Arc<dyn ShardPort>).await;
    let (ground, id) = (ground(), publication(&seat));
    let place = name_in(&seat.head().snapshot().lineage_keys().clone(), 0x80);
    let edit = stage_edit(&seat, &ground, &id, &place, b"r1", 1).await;

    let posted = home.post_staging(SEAT, &edit, None).unwrap();
    assert_eq!(home.post_staging(SEAT, &edit, None).unwrap(), posted, "an edit posted twice is one delivery");
    let owed = side.staging_work(SEAT, 1).await.unwrap();
    assert_eq!(owed.len(), 1);
    assert_eq!(owed[0].edit().unwrap(), edit);
    assert!(home.staging_work(ShardId(1), 1).is_err() && home.staging_work(SEAT, 2).is_err(), "only the seat under its epoch pulls");
    assert_eq!(seat.head().meta.staging_root(), &StagingRoot::EMPTY, "home appends nothing to the owner's stream");

    assert_eq!(deliver_staging(&mut seat, &*side).await.unwrap(), 1);
    assert_eq!(seat.head().meta.staging_root(), &edit.next, "the seat appended the edit to its own stream");
    assert!(side.staging_work(SEAT, 1).await.unwrap().is_empty(), "the acknowledgement settled it");
    home.staging_settled(SEAT, posted).await.expect("the verb that posted it is released");
    assert_eq!(deliver_staging(&mut seat, &*side).await.unwrap(), 0, "nothing is owed twice");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_crash_before_the_acknowledgement_redelivers_the_edit_once() {
    let Seated { loopback, side, port } = seated().await;
    let home = Arc::clone(&loopback.database.home);
    let mut seat = loopback.database.writer_on(SEAT, 1, Arc::clone(&port) as Arc<dyn ShardPort>).await;
    let (ground, id) = (ground(), publication(&seat));
    let place = name_in(&seat.head().snapshot().lineage_keys().clone(), 0x80);
    let edit = stage_edit(&seat, &ground, &id, &place, b"r1", 1).await;
    home.post_staging(SEAT, &edit, None).unwrap();

    // The seat appended the edit and stopped before it acknowledged: home still owes it.
    seat.commit_staging_edit(edit.clone(), None).await.unwrap();
    let appended = seat.last_frame().map(|(version, _)| version);
    assert_eq!(side.staging_work(SEAT, 1).await.unwrap().len(), 1, "an edit nobody acknowledged is handed again");

    assert_eq!(deliver_staging(&mut seat, &*side).await.unwrap(), 1);
    assert_eq!(seat.last_frame().map(|(version, _)| version), appended, "the redelivered edit lands nothing a second time");
    assert_eq!(seat.head().meta.staging_root(), &edit.next);
    assert!(side.staging_work(SEAT, 1).await.unwrap().is_empty());
    assert_eq!(deliver_staging(&mut seat, &*side).await.unwrap(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lost_acknowledgement_is_repeated_and_an_edit_that_no_longer_applies_is_settled_without_an_append() {
    let Seated { loopback, side, port } = seated().await;
    let home = Arc::clone(&loopback.database.home);
    let mut seat = loopback.database.writer_on(SEAT, 1, Arc::clone(&port) as Arc<dyn ShardPort>).await;
    let (ground, id) = (ground(), publication(&seat));
    let place = name_in(&seat.head().snapshot().lineage_keys().clone(), 0x80);
    // Two edits built over the same empty root: the second no longer applies once the first has landed.
    let first = stage_edit(&seat, &ground, &id, &place, b"r1", 1).await;
    let second = stage_edit(&seat, &ground, &id, &place, b"r2", 2).await;
    home.post_staging(SEAT, &first, None).unwrap();

    loopback.plan.drop_next("staging_done", 1);
    assert_eq!(deliver_staging(&mut seat, &*side).await.unwrap(), 1, "the reply was lost and the call repeated");
    assert_eq!(loopback.plan.calls("staging_done"), 2);
    assert!(side.staging_work(SEAT, 1).await.unwrap().is_empty());

    let appended = seat.last_frame().map(|(version, _)| version);
    let late = home.post_staging(SEAT, &second, None).unwrap();
    assert_eq!(deliver_staging(&mut seat, &*side).await.unwrap(), 1, "the seat settles it");
    assert_eq!(seat.last_frame().map(|(version, _)| version), appended, "nothing was appended for it");
    assert_eq!(seat.head().meta.staging_root(), &first.next, "the root is the first edit's: the verb reads it and refuses retryably");
    home.staging_settled(SEAT, late).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_abandon_at_an_owner_seated_elsewhere_releases_its_parts_under_a_receipt() {
    let Seated { loopback, side, port } = seated().await;
    let home = Arc::clone(&loopback.database.home);
    let mut seat = loopback.database.writer_on(SEAT, 1, Arc::clone(&port) as Arc<dyn ShardPort>).await;
    let (ground, id) = (ground(), publication(&seat));
    let place = name_in(&seat.head().snapshot().lineage_keys().clone(), 0x80);
    let edit = stage_edit(&seat, &ground, &id, &place, b"r1", 1).await;
    home.post_staging(SEAT, &edit, None).unwrap();
    assert_eq!(deliver_staging(&mut seat, &*side).await.unwrap(), 1);
    assert!(seat.head().meta.staging_root().charged_bytes() > 0);

    // Home reads the owner's durable head, takes the whole manifest across its owners and builds the release.
    let directory = ground.directory();
    let holding = directory.holding(seat.head().meta.staging_root(), &id).await.unwrap();
    let manifest = manifest_across(&BTreeMap::from([(SEAT, holding)])).unwrap().expect("the owner holds the part");
    let holding = directory.holding(seat.head().meta.staging_root(), &id).await.unwrap();
    let (released, abandon) = directory.abandon_held(&holding, &id, manifest, Timestamp(10), Timestamp(1_000)).await.unwrap();
    ground.pages.finish().await.unwrap();
    let abandon = abandon.expect("a held part is released by an edit");
    assert!(released > 0);

    let posted = home.post_staging(SEAT, &abandon, None).unwrap();
    assert_eq!(deliver_staging(&mut seat, &*side).await.unwrap(), 1);
    home.staging_settled(SEAT, posted).await.unwrap();
    assert_eq!(seat.head().meta.staging_root(), &abandon.next);
    assert_eq!(seat.head().meta.staging_root().charged_bytes(), 0, "the stock is released");
    assert!(directory.retains_abandonment(seat.head().meta.staging_root(), &id, Some(Timestamp(10))).await.unwrap(),
        "the owner retains the abandonment receipt");
    // A repeat of the Abandon, redelivered, lands nothing.
    home.post_staging(SEAT, &abandon, None).unwrap();
    let appended = seat.last_frame().map(|(version, _)| version);
    assert_eq!(deliver_staging(&mut seat, &*side).await.unwrap(), 1);
    assert_eq!(seat.last_frame().map(|(version, _)| version), appended);
}

/// A two-owner publication whose second owner is seated on another node: the part at the seat arrives through the mail, the one at
/// home is ordered by home's own writer, and one `Xact` installs every owner's settlement at one grant, each releasing its root.
/// GUESS: the seat's writer reads home and is read by it through the in-process registry, as `defined` has it; only its own
/// stream is in a database of its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_publication_across_home_and_an_owner_seated_elsewhere_settles_both_at_one_grant() {
    let Seated { loopback, side, port } = seated().await;
    let home = Arc::clone(&loopback.database.home);
    let (mut coordinator, mut seat) = defined_over(&loopback.database, Some(Arc::clone(&port) as Arc<dyn ShardPort>)).await;
    let (ground, id) = (ground(), publication(&coordinator));
    let keys = seat.head().snapshot().lineage_keys().clone();
    let (far, near) = (name_in(&keys, 0x80), name_in(&keys, 0xC0));

    let edit = stage_edit(&seat, &ground, &id, &far, b"r1", 1).await;
    home.post_staging(SEAT, &edit, None).unwrap();
    assert_eq!(deliver_staging(&mut seat, &*side).await.unwrap(), 1);
    stage(&mut coordinator, &ground, &id, &near, b"r2", 2).await;
    assert!(seat.head().meta.staging_root().charged_bytes() > 0 && coordinator.head().meta.staging_root().charged_bytes() > 0);

    let request = prepared(&ground, &id, &coordinator, &seat).await;
    assert_eq!(request.owner_settlements().unwrap().len(), 2, "each owner settles what it holds, the seat's from its durable head");
    let receipt = coordinator.run(&[ShardRequest::Plain(request)]).await.remove(0).expect("the publication commits");
    assert!(applied(receipt.adapter.as_ref().unwrap()));
    let v = first_xact(&loopback.database);
    assert_eq!(receipt.basis.position(), v, "one Xact decides every owner's parts");
    assert_eq!(loopback.database.home.xact_end(Version(v)).await.unwrap(), XactEnd::Commit);
    coordinator.catch_up().await.unwrap();
    seat.catch_up().await.unwrap();
    assert!(written_at(&seat, &far, b"r1").await && written_at(&coordinator, &near, b"r2").await, "every part installed at the one grant");
    assert_eq!(seat.head().meta.staging_root(), &StagingRoot::EMPTY, "the seat released its part in its copy of the Xact");
    assert_eq!(coordinator.head().meta.staging_root(), &StagingRoot::EMPTY);
}

/// Home loses its queue after the owner appended: the caller's retry reads the owner's durable head, finds the part held under its
/// publication key and part name, and builds no edit, so the owner holds exactly one part. (Unrun; the lost queue is a queue that
/// holds nothing, as a restarted home's does.)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stage_retried_after_home_lost_its_queue_lands_one_part() {
    let Seated { loopback, side, port } = seated().await;
    let home = Arc::clone(&loopback.database.home);
    let mut seat = loopback.database.writer_on(SEAT, 1, Arc::clone(&port) as Arc<dyn ShardPort>).await;
    let (ground, id) = (ground(), publication(&seat));
    let place = name_in(&seat.head().snapshot().lineage_keys().clone(), 0x80);
    let edit = stage_edit(&seat, &ground, &id, &place, b"r1", 1).await;
    home.post_staging(SEAT, &edit, None).unwrap();
    assert_eq!(deliver_staging(&mut seat, &*side).await.unwrap(), 1, "the owner appended it");
    let appended = seat.last_frame().map(|(version, _)| version);

    // Home stops before it answers; its queue is gone. The caller repeats the Stage over the owner's durable head.
    let key = PartKey { cell: PartCell::at(cell_of(&seat, &place, b"r1")), name: vec![1] };
    let part = Part::new(Vec::new(), vec![put(&place, b"r1")], None).unwrap();
    let root = seat.head().meta.staging_root().clone();
    let (staged, again) = ground.directory().stage(&root, &id, key, None, part, ground.limit, None).await.unwrap();
    assert!(again.is_none(), "the part is held under its publication key and name: no second edit");
    assert_eq!(seat.last_frame().map(|(version, _)| version), appended);
    let holding = ground.directory().holding(&root, &id).await.unwrap();
    let manifest = manifest_across(&BTreeMap::from([(SEAT, holding)])).unwrap().expect("one part is held");
    assert_eq!(staged.manifest, manifest, "the retry answers the manifest of the one part");
}

/// SHARD-v2 R37, R57 §7 (974aa8f1d1 `StagingWork`, d0c527867b `retire_unheld_payloads`): the key custody of a protected part staged
/// at an owner seated elsewhere. Home builds the edit on its own ground and posts it; the key is claimed at the Stage, and a
/// retirement judged over the roots as they are once the seat appended the edit keeps it, however many times the edit is
/// redelivered; the Abandon the seat appends releases the part, and the next retirement retires its keys exactly once, a
/// redelivered Abandon and a repeated retirement retiring nothing more. GUESSED fixtures (unrun): `staged::Custody` as home's
/// ground, the protected part prepared with `at_attach_grant` over the seat's placement without anchors, home's own root empty
/// (no part lies at home).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_seated_owner_s_protected_part_keeps_its_keys_until_its_abandon_is_appended_and_retires_them_once() {
    use rtdb_writer::publication::{PreparedStagePart, StagingPages as _};

    let Seated { loopback, side, port } = seated().await;
    let home = Arc::clone(&loopback.database.home);
    let mut seat = loopback.database.writer_on(SEAT, 1, Arc::clone(&port) as Arc<dyn ShardPort>).await;
    let custody = super::staged::Custody::new();
    let (ground, id) = (custody.ground(), publication(&seat));
    let place = name_in(&seat.head().snapshot().lineage_keys().clone(), 0x80);
    let key = PartKey { cell: PartCell::at(cell_of(&seat, &place, b"r1")), name: vec![1] };
    let part = Part::new(Vec::new(), vec![super::placed::put_with(&place, b"r1", &[b"unit/seated"], None)], None).unwrap();
    let prepared = PreparedStagePart::at_attach_grant(part, seat.head().meta.shard_placement().closure_versions(), None, rtdb_fold_core::erasure::LedgerMark::empty()).unwrap();
    let (_, edit) = ground.directory().stage(seat.head().meta.staging_root(), &id, key, None, prepared, ground.limit, None).await.unwrap();
    ground.pages.finish().await.unwrap();
    let edit = edit.expect("a new part edits the root");
    let keys = custody.claim(&edit.next).await;
    assert!(!keys.is_empty(), "the protected part names its payload keys");
    let roots = |seat: &ShardWriter| vec![StagingRoot::EMPTY, seat.head().meta.staging_root().clone()];

    // Nothing the seat appended yet names the keys, but a retirement is judged only over the roots read after the seat
    // appended: once it did (and again after a redelivery), the key survives.
    home.post_staging(SEAT, &edit, None).unwrap();
    assert_eq!(deliver_staging(&mut seat, &*side).await.unwrap(), 1);
    ground.pages.retire_unheld_payloads(&roots(&seat)).await.unwrap();
    home.post_staging(SEAT, &edit, None).unwrap();
    assert_eq!(deliver_staging(&mut seat, &*side).await.unwrap(), 1, "redelivered, it lands nothing");
    ground.pages.retire_unheld_payloads(&roots(&seat)).await.unwrap();
    assert!(custody.retired().is_empty(), "the seat's root names the keys while the part is held");

    // The Abandon the seat appends releases the part; only then do its keys retire.
    let directory = ground.directory();
    let holding = directory.holding(seat.head().meta.staging_root(), &id).await.unwrap();
    let manifest = manifest_across(&BTreeMap::from([(SEAT, holding)])).unwrap().expect("the owner holds the part");
    let holding = directory.holding(seat.head().meta.staging_root(), &id).await.unwrap();
    let (_, abandon) = directory.abandon_held(&holding, &id, manifest, Timestamp(10), Timestamp(1_000)).await.unwrap();
    ground.pages.finish().await.unwrap();
    let abandon = abandon.expect("a held part is released by an edit");
    home.post_staging(SEAT, &abandon, None).unwrap();
    ground.pages.retire_unheld_payloads(&roots(&seat)).await.unwrap();
    assert!(custody.retired().is_empty(), "posted is not appended: the seat's stream still names the part");
    assert_eq!(deliver_staging(&mut seat, &*side).await.unwrap(), 1);
    ground.pages.retire_unheld_payloads(&roots(&seat)).await.unwrap();
    assert_eq!(custody.retired().into_iter().collect::<std::collections::BTreeSet<_>>(), keys, "the released part's keys retire");
    assert_eq!(custody.retired().len(), keys.len(), "each one time");

    home.post_staging(SEAT, &abandon, None).unwrap();
    assert_eq!(deliver_staging(&mut seat, &*side).await.unwrap(), 1, "a redelivered Abandon lands nothing");
    ground.pages.retire_unheld_payloads(&roots(&seat)).await.unwrap();
    assert_eq!(custody.retired().len(), keys.len(), "a repeated retirement retires nothing more");
}
