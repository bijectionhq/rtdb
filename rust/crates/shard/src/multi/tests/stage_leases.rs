//! Stage leases of placed staging (SHARD-v2 R37, R57 §7; R71 at N > 1): a part staged at an owner carries a renewable lease; its
//! owner's append of a Stage or renewal is granted strictly before the lease's cutoff on home's keeper-witnessed time, at an owner
//! seated here or on another node (`StagingWork`); a Publish decides every owner's parts at one grant, refused unless it lies before
//! the earliest deadline of all of them; a lapsed part is discarded with its stock and its payload keys retire.
//!
//! Unrun (no build in this lane). Guessed fixtures, marked GUESS: a home log whose keepers witness every append at a fixed instant
//! (`Database::witnessed`) with a seat writer whose own clock is `MIN`, so its grants take home's witness (as in production); leases
//! admitted by hand (`StageLease::Admitted`), as the writer's keeper witness admits them; and the grant time of the first appends
//! of such a database being the witness itself.

use crate::HeadPlacement as _;
use std::collections::BTreeMap;

use rtdb_fold_persisted::history::{StagingRoot, StagingRootEdit};
use rtdb_tx::publication::{Part, PartCell, PartKey, PublicationId, StageLease};
use rtdb_value::{error::{ConflictKind, Kind}, hash::Digest, timestamp::Timestamp};
use rtdb_writer::publication::{StagedPart, StagingGround};

use super::expiring::applied;
use super::placed::{defined, name_in, put, put_with, written_at};
use super::remote_topology::{HOME_DATABASE, Loopback};
use super::staged::{cell_of, ground, prepared, publication, Custody};
use super::*;
use crate::multi::remote::seated::deliver_staging;
use crate::{DropReplies, HomeSide, MemoryShardDatabases, prepare_own};

const SEAT: ShardId = ShardId(2);

/// The keepers' witness of every append of the seat tests' home log.
const WITNESS: i64 = 50_000;

fn admitted(until: i64, witnessed_upper: i64) -> StageLease {
    StageLease::Admitted { until: Timestamp(until), witnessed_upper: Timestamp(witnessed_upper) }
}

/// What a leased Stage of the part `name` putting `row` at `place` builds over `writer`'s head, as the shard runtime's Stage builds
/// it: the part's address, its answer, the edit that installs it (`None` where the owner holds it already) and the cutoff its
/// owner's append is granted before. Nothing is appended.
async fn leased_edit(
    writer: &ShardWriter, ground: &StagingGround, id: &PublicationId, place: &[u8], row: &[u8], name: u8, lease: StageLease,
    expected: Option<Digest>,
) -> (PartKey, StagedPart, Option<StagingRootEdit>, Option<Timestamp>) {
    let key = PartKey { cell: PartCell::at(cell_of(writer, place, row)), name: vec![name] };
    let part = Part::new(Vec::new(), vec![put(place, row)], None).unwrap().with_stage_lease(Some(lease));
    let root = writer.head().meta.staging_root().clone();
    let cutoff = ground.directory().stage_lease_cutoff(&root, id, &key, &part).await.unwrap();
    let (staged, edit) = ground.directory().stage(&root, id, key.clone(), expected, part, ground.limit, None).await.unwrap();
    ground.pages.finish().await.unwrap();
    (key, staged, edit, cutoff)
}

/// Stages a leased part at its owner `writer` as an append with no cutoff, as a test of what follows needs it held.
async fn stage_leased(writer: &mut ShardWriter, ground: &StagingGround, id: &PublicationId, place: &[u8], row: &[u8], name: u8, lease: StageLease) {
    let (_, _, edit, _) = leased_edit(writer, ground, id, place, row, name, lease, None).await;
    writer.commit_staging_edit(edit.expect("a new part edits the root"), None).await.unwrap();
}

/// The deadline of the lease `writer`'s root holds at `key` of `id`, `None` where it holds none or the part has no lease.
async fn held_lease(writer: &ShardWriter, ground: &StagingGround, id: &PublicationId, key: &PartKey) -> Option<Timestamp> {
    ground.directory().held_part(writer.head().meta.staging_root(), id, key).await.unwrap().and_then(|part| part.lease_until)
}

/// Shard 2, seated on node B, over a home whose keepers witness every append at [`WITNESS`]; its writer takes its grants' time from
/// home's witness (clock `MIN`). GUESS: the fixtures of `remote_staging`, over a witnessed database.
async fn seated() -> (Loopback, Arc<dyn HomeSide>, ShardWriter) {
    let loopback = Loopback {
        database: Database::witnessed(WITNESS), databases: Arc::new(MemoryShardDatabases::new()), plan: DropReplies::new(),
    };
    let home = &loopback.database.home;
    home.place_seated(vec![quarter(0x80)], SEAT, 1, "node-b".to_owned()).await.unwrap();
    prepare_own(home, SEAT, &*loopback.shards(), HOME_DATABASE, 16).await.unwrap();
    let side = loopback.side(home);
    let port = loopback.node_of(2, Arc::clone(&side)).await;
    let seat = loopback.database.writer_with_clock(SEAT, 1, port as Arc<dyn ShardPort>, Arc::new(NoClaims), Timestamp::MIN).await;
    (loopback, side, seat)
}

/// A lease at an owner seated on another node is installed by the seat's append and renewed by a later one: the renewal keeps the
/// part's digest and manifest, is bounded by the lease it extends, and lands at the seat as the Stage did.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lease_at_an_owner_seated_elsewhere_is_installed_by_the_seat_and_renewed_by_a_later_append() {
    let (loopback, side, mut seat) = seated().await;
    let home = Arc::clone(&loopback.database.home);
    let (ground, id) = (ground(), publication(&seat));
    let place = name_in(&seat.head().snapshot().lineage_keys().clone(), 0x80);

    let (key, staged, edit, cutoff) = leased_edit(&seat, &ground, &id, &place, b"r1", 1, admitted(60_000, WITNESS), None).await;
    assert_eq!(cutoff, Some(Timestamp(60_000)), "a new lease is appended while it is live");
    let posted = home.post_staging(SEAT, &edit.expect("a new part edits the root"), cutoff).unwrap();
    assert_eq!(side.staging_work(SEAT, 1).await.unwrap()[0].lease_cutoff, cutoff, "the mail carries the cutoff to the seat");
    assert_eq!(deliver_staging(&mut seat, &*side).await.unwrap(), 1);
    home.staging_settled(SEAT, posted).await.unwrap();
    assert_eq!(held_lease(&seat, &ground, &id, &key).await, Some(Timestamp(60_000)), "the seat installed the lease at its own append");

    // The renewal extends it: the same body at the same address, the held digest expected, a later deadline.
    let (_, renewed, edit, cutoff) = leased_edit(&seat, &ground, &id, &place, b"r1", 1, admitted(70_000, WITNESS), Some(staged.part)).await;
    assert_eq!((renewed.part, renewed.manifest), (staged.part, staged.manifest), "a renewal changes neither the part nor its manifest");
    assert_eq!(cutoff, Some(Timestamp(60_000)), "a renewal is ordered while the lease it extends is live");
    let posted = home.post_staging(SEAT, &edit.expect("a longer lease edits the root"), cutoff).unwrap();
    assert_eq!(deliver_staging(&mut seat, &*side).await.unwrap(), 1);
    home.staging_settled(SEAT, posted).await.unwrap();
    assert_eq!(held_lease(&seat, &ground, &id, &key).await, Some(Timestamp(70_000)), "the renewal landed at the seat");

    // A repeat of the renewal lands nothing: the lease is the one the root holds.
    let appended = seat.last_frame().map(|(version, _)| version);
    let (_, _, again, _) = leased_edit(&seat, &ground, &id, &place, b"r1", 1, admitted(70_000, WITNESS), Some(staged.part)).await;
    assert!(again.is_none(), "an equal lease edits nothing");
    assert_eq!(seat.last_frame().map(|(version, _)| version), appended);
}

/// A lease whose deadline the keepers' witness had reached when the seat's append was granted is refused at the seat: the edit is
/// settled without landing, the owner's root is the one it held, and the verb that posted it reads the root and refuses retryably.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lease_that_lapsed_before_the_seat_appended_it_lands_nothing_and_is_settled() {
    let (loopback, side, mut seat) = seated().await;
    let home = Arc::clone(&loopback.database.home);
    let (ground, id) = (ground(), publication(&seat));
    let place = name_in(&seat.head().snapshot().lineage_keys().clone(), 0x80);
    let before = seat.head().meta.staging_root().clone();

    // Admitted at 40_000 for 10_000 micros, appended at the keepers' 50_000: the deadline is reached at the grant.
    let (key, _, edit, cutoff) = leased_edit(&seat, &ground, &id, &place, b"r1", 1, admitted(WITNESS, 40_000), None).await;
    let posted = home.post_staging(SEAT, &edit.expect("a new part edits the root"), cutoff).unwrap();
    assert_eq!(deliver_staging(&mut seat, &*side).await.unwrap(), 1, "the seat settles an edit it refused");
    home.staging_settled(SEAT, posted).await.unwrap();
    assert_eq!(seat.head().meta.staging_root(), &before, "the lapsed lease installed nothing");
    assert_eq!(held_lease(&seat, &ground, &id, &key).await, None);
    assert!(side.staging_work(SEAT, 1).await.unwrap().is_empty());

    // The same edit with no cutoff, as an unleased Stage posts it, lands: it is the cutoff that refused it.
    let (_, _, edit, _) = leased_edit(&seat, &ground, &id, &place, b"r1", 1, admitted(WITNESS, 40_000), None).await;
    home.post_staging(SEAT, &edit.expect("the root is as it was"), None).unwrap();
    assert_eq!(deliver_staging(&mut seat, &*side).await.unwrap(), 1);
    assert_ne!(seat.head().meta.staging_root(), &before);
}

/// An owner whose writer runs here refuses the append of a lease at or past its cutoff, with the typed code, and leaves its root.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_local_owner_refuses_the_append_of_a_lease_its_cutoff_has_passed() {
    let database = Database::witnessed(WITNESS);
    database.home.place(vec![quarter(0x80)], SEAT, 1).await.unwrap();
    let mut two = database.writer_witnessed(SEAT, 1).await;
    let (ground, id) = (ground(), publication(&two));
    let place = name_in(&two.head().snapshot().lineage_keys().clone(), 0x80);

    let (key, _, edit, _) = leased_edit(&two, &ground, &id, &place, b"r1", 1, admitted(WITNESS + 5_000, WITNESS - 1), None).await;
    let edit = edit.expect("a new part edits the root");
    let refused = two.commit_staging_edit(edit.clone(), Some(Timestamp(WITNESS))).await.unwrap_err();
    assert_eq!(refused.code, rtdb_writer::errors::STAGE_LEASE_LAPSED);
    assert!(refused.is(&Kind::Conflict(ConflictKind::PublicationMoved)));
    assert_eq!(two.head().meta.staging_root(), &StagingRoot::EMPTY, "a refused append folds nothing");
    assert_eq!(held_lease(&two, &ground, &id, &key).await, None);

    two.commit_staging_edit(edit, Some(Timestamp(WITNESS + 5_000))).await.expect("granted before its cutoff, it lands");
    assert_eq!(held_lease(&two, &ground, &id, &key).await, Some(Timestamp(WITNESS + 5_000)));
}

/// A Publish decides the parts of every owner at one grant and carries the earliest deadline of all of them: refused, atomically,
/// when one owner's part has lapsed at the grant; no owner installs a row or releases a part. GUESS: the grants of this fixture lie
/// at or past its writers' clock of 1_000, so a deadline of 500 is past, and `i64::MAX` never is.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_publish_is_refused_at_every_owner_when_one_owners_part_has_lapsed() {
    let (_database, mut home, mut two) = defined().await;
    let (ground, id) = (ground(), publication(&home));
    let keys = two.head().snapshot().lineage_keys().clone();
    let (far, near) = (name_in(&keys, 0x80), name_in(&keys, 0xC0));
    stage_leased(&mut two, &ground, &id, &far, b"r1", 1, admitted(500, 100)).await;
    stage_leased(&mut home, &ground, &id, &near, b"r2", 2, admitted(i64::MAX, 100)).await;
    let (held_two, held_home) = (two.head().meta.staging_root().clone(), home.head().meta.staging_root().clone());

    let request = prepared(&ground, &id, &home, &two).await;
    assert_eq!(request.publication_live_until(), Some(Timestamp(500)), "the decision carries the earliest deadline across owners");
    let refused = home.run(&[ShardRequest::Plain(request)]).await.remove(0).unwrap_err();
    assert!(refused.is(&Kind::Conflict(ConflictKind::PublicationMoved)), "{refused:?}");
    home.catch_up().await.unwrap();
    two.catch_up().await.unwrap();
    assert!(!written_at(&two, &far, b"r1").await && !written_at(&home, &near, b"r2").await, "no owner installs a row");
    assert_eq!((two.head().meta.staging_root(), home.head().meta.staging_root()), (&held_two, &held_home), "every owner keeps its part");
}

/// The same publication with every part live at the grant commits, and each owner releases its part in the one `Xact`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_publish_of_parts_live_at_every_owner_commits_and_each_owner_releases_its_part() {
    let (_database, mut home, mut two) = defined().await;
    let (ground, id) = (ground(), publication(&home));
    let keys = two.head().snapshot().lineage_keys().clone();
    let (far, near) = (name_in(&keys, 0x80), name_in(&keys, 0xC0));
    stage_leased(&mut two, &ground, &id, &far, b"r1", 1, admitted(i64::MAX, 100)).await;
    stage_leased(&mut home, &ground, &id, &near, b"r2", 2, admitted(i64::MAX - 1, 100)).await;

    let request = prepared(&ground, &id, &home, &two).await;
    assert_eq!(request.publication_live_until(), Some(Timestamp(i64::MAX - 1)));
    let receipt = home.run(&[ShardRequest::Plain(request)]).await.remove(0).expect("every part is live at the grant");
    assert!(applied(receipt.adapter.as_ref().unwrap()));
    home.catch_up().await.unwrap();
    two.catch_up().await.unwrap();
    assert!(written_at(&two, &far, b"r1").await && written_at(&home, &near, b"r2").await);
    assert_eq!((two.head().meta.staging_root(), home.head().meta.staging_root()), (&StagingRoot::EMPTY, &StagingRoot::EMPTY));
}

/// A lapsed part is discarded at its owner as an edit of the owner's own root, with its stock, and the keys of its payload retire
/// once no owner's root names them, exactly once; a part of another owner that is live stays, and a replay edits nothing.
/// GUESS: `staged::Custody` as the ground's key custody, the protected part prepared without anchors, as `remote_staging` has it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lapsed_part_is_discarded_with_its_stock_and_its_payload_keys_retire_once() {
    use rtdb_writer::publication::{PreparedStagePart, StagingPages as _};

    let (_database, mut home, mut two) = defined().await;
    let custody = Custody::new();
    let (ground, id) = (custody.ground(), publication(&home));
    let keys = two.head().snapshot().lineage_keys().clone();
    let (far, near) = (name_in(&keys, 0x80), name_in(&keys, 0xC0));
    stage_leased(&mut home, &ground, &id, &near, b"r2", 2, admitted(i64::MAX, 100)).await;

    let key = PartKey { cell: PartCell::at(cell_of(&two, &far, b"r1")), name: vec![1] };
    let part = Part::new(Vec::new(), vec![put_with(&far, b"r1", &[b"unit/lapsed"], None)], None).unwrap()
        .with_stage_lease(Some(admitted(500, 100)));
    let prepared = PreparedStagePart::at_attach_grant(part, two.head().meta.shard_placement().closure_versions(), None, rtdb_fold_core::erasure::LedgerMark::empty()).unwrap();
    let (_, edit) = ground.directory().stage(two.head().meta.staging_root(), &id, key, None, prepared, ground.limit, None).await.unwrap();
    ground.pages.finish().await.unwrap();
    let edit = edit.expect("a new part edits the root");
    let payloads = custody.claim(&edit.next).await;
    assert!(!payloads.is_empty(), "the protected part names its payload keys");
    two.commit_staging_edit(edit, None).await.unwrap();

    let heads = |home: &ShardWriter, two: &ShardWriter| BTreeMap::from([(ShardId::HOME, home.head().clone()), (SEAT, two.head().clone())]);
    assert!(crate::staging::discard_lapsed_edits(&ground, &heads(&home, &two), Timestamp(499)).await.unwrap().is_empty(),
        "a lease is live until its deadline");
    let edits = crate::staging::discard_lapsed_edits(&ground, &heads(&home, &two), Timestamp(500)).await.unwrap();
    assert_eq!(edits.iter().map(|(shard, _)| *shard).collect::<Vec<_>>(), vec![SEAT], "only the owner whose part lapsed edits its root");
    ground.pages.finish().await.unwrap();
    for (_, edit) in edits {
        two.commit_staging_edit(edit, None).await.unwrap();
    }
    assert_eq!(two.head().meta.staging_root(), &StagingRoot::EMPTY, "the lapsed part's stock returned to its owner");
    assert!(home.head().meta.staging_root().charged_bytes() > 0, "a live part of another owner stays");

    let roots = || vec![home.head().meta.staging_root().clone(), two.head().meta.staging_root().clone()];
    assert!(custody.retired().is_empty(), "keys retire after the edit, judged over the roots as they are");
    ground.pages.retire_unheld_payloads(&roots()).await.unwrap();
    assert_eq!(custody.retired().into_iter().collect::<std::collections::BTreeSet<_>>(), payloads, "the lapsed part's keys retire");
    assert_eq!(custody.retired().len(), payloads.len(), "each one time");
    ground.pages.retire_unheld_payloads(&roots()).await.unwrap();
    assert_eq!(custody.retired().len(), payloads.len(), "a repeated retirement retires nothing more");
    assert!(crate::staging::discard_lapsed_edits(&ground, &heads(&home, &two), Timestamp(i64::MAX - 2)).await.unwrap().is_empty(),
        "a replay edits nothing");
}
