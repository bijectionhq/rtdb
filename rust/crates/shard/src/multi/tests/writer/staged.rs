//! A database of shards stages, hands off and publishes staged parts through its writer (SHARD-v2 R37, R57 §7): the writer no
//! longer refuses Stage at N > 1, a part is staged at the owner of its cells, a split while parts are staged carries the moved
//! cells' parts to the receiver before its `Adopted`, and a Publish settles every owner's parts at one grant, answered at
//! home's receipt and replayed from it.
//!
//! Unrun (no build in this lane). Guessed fixtures: empty parts at cells inside and outside the split's prefixes (an empty part
//! lies in any cell span), and the receiver's head read through the runtime's read side.

use std::num::NonZeroU32;

use rtdb_format::log_record::shard::{PlaceRange, ShardId};
use rtdb_tx::publication::{Part, PartCell, PartKey, PublicationId};
use rtdb_typed::submit::{Evidence, SubmitSeal};
use rtdb_value::{cell::Cell as Coordinate, coord::{DatabaseId, LogId}, labels::DecisionVisibility};
use rtdb_writer::publication::PublicationAdmission;

use super::*;
use crate::WriterShards;

/// The places the split gives shard 1: every cell from prefix `0x40` to prefix `0x80`.
fn moved_places() -> Vec<PlaceRange> { vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }] }

fn inside() -> PartCell { PartCell::at(Coordinate::At(0x50 << 56)) }

fn outside() -> PartCell { PartCell::at(Coordinate::At(0x10 << 56)) }

fn empty() -> Part { Part::new(Vec::new(), Vec::new(), None).unwrap() }

/// A database of two shards, its writer's handle, the admission of its adapter writer and a publication of it.
async fn two_shards(cell: &Cell) -> (WriterHandle, PublicationAdmission, PublicationId) {
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    ShardPlane::default().start_fixture(&mut writer, NonZeroU32::new(2).unwrap()).await.unwrap();
    let admission = PublicationAdmission { writer: writer.writes().adapter_writer().await.unwrap(), grant: None };
    let id = PublicationId { database: LogId::of(DatabaseId(*DATABASE.as_bytes())), principal: [3; 32], key: vec![4; 16] };
    (WriterHandle::fixture(writer), admission, id)
}

/// What `shard` charges of its staging stock, read through the runtime's read side.
async fn charged(writer: &WriterHandle, shard: ShardId) -> u64 {
    let reads = writer.shard_reads().await.unwrap().expect("the runtime runs");
    let reader = &reads.readers[&shard];
    reader.fresh(None).await.unwrap();
    reader.head().unwrap().meta.staging_root().charged_bytes()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_database_of_shards_stages_carries_its_parts_through_a_split_and_publishes_them_as_one_decision() {
    let cell = Cell::new();
    let (writer, admission, id) = two_shards(&cell).await;
    let low = PartKey { cell: outside(), name: vec![1] };
    let high = PartKey { cell: inside(), name: vec![2] };
    let first = writer.stage_publication_part(admission, id.clone(), low, None, empty()).await
        .expect("a database of shards stages (the N > 1 refusal is lifted)");
    let second = writer.stage_publication_part(admission, id.clone(), high.clone(), None, empty()).await.unwrap();
    assert_ne!(first.manifest, second.manifest, "a Stage answers the manifest of the whole publication");
    assert!(charged(&writer, ShardId::HOME).await > 0, "home owns every cell before the split, so it holds both parts");

    // A split while the parts are staged: the part of the moved cells reaches the receiver before its Adopted, and the giver
    // retires it once the receiver's Adopted is durable.
    writer.split_shard(ShardId::HOME, ShardId(1), moved_places()).await.expect("a giver holding staged parts splits");
    assert!(charged(&writer, ShardId(1)).await > 0, "the receiver holds the part of its cells");
    // The moved part lives at its new owner: a replacement is ordered there.
    let replaced = writer.stage_publication_part(admission, id.clone(), high, Some(second.part), empty()).await.unwrap();
    assert_eq!(replaced, second, "the same body at the same address is the durable part");

    let (receipt, _) = writer.publish_publication(
        admission, id.clone(), second.manifest, None, None, DecisionVisibility::unrestricted(), SubmitSeal::ReceiptOnly,
    ).await.expect("the parts of both owners publish as one decision");
    assert!(matches!(receipt.adapter, Some(Evidence::Applied { .. })), "{receipt:?}");
    assert_eq!(charged(&writer, ShardId::HOME).await, 0, "home settled its part at the grant");
    assert_eq!(charged(&writer, ShardId(1)).await, 0, "the receiver settled the moved part at the same grant");

    let (replayed, _) = writer.publish_publication(
        admission, id.clone(), second.manifest, None, None, DecisionVisibility::unrestricted(), SubmitSeal::ReceiptOnly,
    ).await.unwrap();
    assert!(replayed.replayed, "a retry answers home's receipt");
    assert_eq!(replayed.basis, receipt.basis);
    // A late Stage cannot reopen the completed key.
    assert!(writer.stage_publication_part(admission, id, PartKey { cell: outside(), name: vec![3] }, None, empty()).await.is_err());
}

/// An empty part leased until `until`, as the hosted Stage asks for it; the writer admits it on the keepers' witness.
fn leased(until: i64) -> Part {
    use rtdb_tx::publication::StageLease;
    empty().with_stage_lease(Some(StageLease::Requested { until: rtdb_value::timestamp::Timestamp(until) }))
}

/// SHARD-v2 R37, R71 at N > 1: a database of shards admits a stage lease (the N > 1 refusal is lifted), a split carries it with the
/// moved part, and the receiver judges it as the giver did: a Publish at a grant past its deadline is refused, atomically, and the
/// receiver keeps the part. Unrun; guessed fixtures: the keepers' clock set by `cell.at`, and an empty part in the moved cells.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stage_lease_is_carried_across_a_split_and_a_publish_past_it_is_refused_at_the_receiver() {
    use rtdb_value::error::{ConflictKind, Kind};

    let cell = Cell::new();
    let (writer, admission, id) = two_shards(&cell).await;
    let high = PartKey { cell: inside(), name: vec![2] };
    cell.at(10_000);
    let staged = writer.stage_publication_part(admission, id.clone(), high, None, leased(20_000)).await
        .expect("a lease is admitted at an owner of a database of shards");
    writer.split_shard(ShardId::HOME, ShardId(1), moved_places()).await.expect("a giver holding a leased part splits");
    assert!(charged(&writer, ShardId(1)).await > 0, "the receiver holds the leased part of its cells");

    cell.at(25_000);
    let refused = writer.publish_publication(
        admission, id.clone(), staged.manifest, None, None, DecisionVisibility::unrestricted(), SubmitSeal::ReceiptOnly,
    ).await.unwrap_err();
    assert!(refused.is(&Kind::Conflict(ConflictKind::PublicationMoved)), "the receiver carries the lease the giver held: {refused:?}");
    assert!(charged(&writer, ShardId(1)).await > 0, "a refused Publish settles no owner's part");
}

/// A lease is renewed at the part's owner after a split, the receiver, with the part's digest and manifest unchanged; a Publish past
/// the first deadline and before the renewed one commits, each owner releasing its part at the one grant. Unrun; guessed fixtures
/// as above.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stage_lease_renewed_at_the_receiver_after_a_split_keeps_the_publication_live() {
    let cell = Cell::new();
    let (writer, admission, id) = two_shards(&cell).await;
    let (low, high) = (PartKey { cell: outside(), name: vec![1] }, PartKey { cell: inside(), name: vec![2] });
    cell.at(10_000);
    writer.stage_publication_part(admission, id.clone(), low, None, leased(30_000)).await.unwrap();
    let staged = writer.stage_publication_part(admission, id.clone(), high.clone(), None, leased(20_000)).await.unwrap();
    writer.split_shard(ShardId::HOME, ShardId(1), moved_places()).await.unwrap();

    cell.at(15_000);
    let renewed = writer.stage_publication_part(admission, id.clone(), high, Some(staged.part), leased(40_000)).await
        .expect("a lease is renewed at the owner the part moved to, while it is live");
    assert_eq!(renewed, staged, "a renewal changes neither the part nor the manifest");

    // Past the first deadline of the moved part (20_000), before every renewed or original deadline that remains.
    cell.at(25_000);
    let (receipt, _) = writer.publish_publication(
        admission, id, staged.manifest, None, None, DecisionVisibility::unrestricted(), SubmitSeal::ReceiptOnly,
    ).await.expect("every part is live at the grant");
    assert!(matches!(receipt.adapter, Some(Evidence::Applied { .. })), "{receipt:?}");
    assert_eq!((charged(&writer, ShardId::HOME).await, charged(&writer, ShardId(1)).await), (0, 0), "each owner released its part");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_abandonment_across_owners_releases_every_owner_s_parts_once() {
    let cell = Cell::new();
    let (writer, admission, id) = two_shards(&cell).await;
    writer.split_shard(ShardId::HOME, ShardId(1), moved_places()).await.unwrap();
    writer.stage_publication_part(admission, id.clone(), PartKey { cell: outside(), name: vec![1] }, None, empty()).await.unwrap();
    let staged = writer.stage_publication_part(admission, id.clone(), PartKey { cell: inside(), name: vec![2] }, None, empty()).await.unwrap();
    assert!(charged(&writer, ShardId::HOME).await > 0 && charged(&writer, ShardId(1)).await > 0, "each part lives at its cells' owner");

    let released = writer.abandon_publication(admission, id.clone(), staged.manifest).await.unwrap();
    assert!(released > 0);
    assert_eq!((charged(&writer, ShardId::HOME).await, charged(&writer, ShardId(1)).await), (0, 0));
    assert_eq!(writer.abandon_publication(admission, id.clone(), staged.manifest).await.unwrap(), released, "a retry answers the release");
    assert!(writer.stage_publication_part(admission, id, PartKey { cell: inside(), name: vec![2] }, None, empty()).await.is_err(),
        "a late Stage of the abandoned key is refused at every owner");
}

/// SHARD-v2 R56 §5.1: a Publish whose terminal part erases by unit is a scoped erase `Xact`, which only a placed database grants,
/// scoped from its first `Place`; before it the Publish is refused before any owner is held, and every owner keeps its parts.
/// Guessed fixture: the terminal part's erase op, in a database of shards never placed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_publish_that_erases_by_unit_before_the_first_place_is_refused_and_settles_nothing() {
    use rtdb_typed::submit::{EraseUnits, Mutation};
    let cell = Cell::new();
    let (writer, admission, id) = two_shards(&cell).await;
    let staged = writer.stage_publication_part(admission, id.clone(), PartKey { cell: outside(), name: vec![1] }, None, empty()).await.unwrap();
    let erase = Mutation::Erase(EraseUnits { units: [b"subject".to_vec()].into(), permit: [7; 32], hold: None });
    let tail = Part::new(Vec::new(), vec![erase], None).unwrap();
    let refused = writer.publish_publication(
        admission, id, staged.manifest, Some(tail), None, DecisionVisibility::unrestricted(), SubmitSeal::ReceiptOnly,
    ).await.unwrap_err();
    assert_eq!(refused.code, crate::errors::PUBLISH_SCOPED_ERASE);
    assert!(charged(&writer, ShardId::HOME).await > 0, "the staged part is kept");
}

/// SHARD-v2 R40 (K1 points 3 to 7): a staged Publish carries a reservation turn and is ordered by home's book like any turn-bearing
/// decision, whichever owners its parts lie at. The holder redeems a deciding conflict at home (one record, single use), publishes
/// the parts under the ticket, and the turn ends with the publication's receipt; another principal's ticket is refused before any
/// owner settles a part, so every part is kept and the holder's own publication goes on. Guessed fixtures: the redeemed footprint
/// is a predicate no staged part touches, and the lease is long enough that the turn never lapses mid-test.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_staged_publish_takes_its_turn_and_settles_it_with_its_receipt() {
    use std::num::NonZeroU64;
    use rtdb_typed::{
        filter::{Predicate, ValidSelect},
        model::TableName,
        reservation::{AfterConflict, Requirement, ConflictId, Footprint, Limits, Turn},
    };
    use rtdb_value::timestamp::Timestamp;

    let cell = Cell::new();
    let (writer, admission, id) = two_shards(&cell).await;
    writer.split_shard(ShardId::HOME, ShardId(1), moved_places()).await.unwrap();
    writer.stage_publication_part(admission, id.clone(), PartKey { cell: outside(), name: vec![1] }, None, empty()).await.unwrap();
    let staged = writer.stage_publication_part(admission, id.clone(), PartKey { cell: inside(), name: vec![2] }, None, empty()).await.unwrap();

    let turns = writer.turns().await.unwrap();
    turns.set_limits(Limits { outstanding: NonZeroU32::new(8).unwrap(), attempt_lease_micros: NonZeroU64::new(60_000_000).unwrap() });
    let class = Requirement::clauses(&[[[1; 32]]], |set| set).unwrap();
    let predicate = Predicate {
        table: TableName::new("app", "items").unwrap(), places: [b"a".to_vec()].into(), families: Default::default(),
        valid: ValidSelect::All, filter: None,
    };
    let conflict = |principal: u8, attempt: u8| AfterConflict::new(*DATABASE.as_bytes(), [principal; 32], 0, Ok(vec![Footprint::Predicate(predicate.clone())]))
        .redeeming(ConflictId { predecessor: 0, attempt: [attempt; 32] });
    let holder = turns.redeem_conflict(conflict(3, 7), class.clone(), Timestamp(i64::MAX)).await.expect("home redeems the deciding conflict");
    assert_eq!(turns.redeem_conflict(conflict(3, 7), class.clone(), Timestamp(i64::MAX)).await.unwrap().ticket.sequence(), holder.ticket.sequence(),
        "a lost reply replays the original grant, not a second turn");
    assert_eq!(turns.redeem_conflict(conflict(4, 7), class.clone(), Timestamp(i64::MAX)).await.unwrap_err().code, rtdb_tx::errors::RESERVATION_REDEEMED,
        "a ticket is single use: another caller of the identity is refused");
    assert_eq!(turns.redeem_conflict(conflict(3, 11), class.clone(), Timestamp(i64::MAX)).await.unwrap_err().code, rtdb_tx::errors::RESERVATION_REDEEMED,
        "the same caller with a different attempt is refused");
    let stranger = turns.redeem_conflict(conflict(9, 8), class.clone(), Timestamp(i64::MAX)).await.unwrap();

    let refused = writer.publish_publication_ordered(
        admission, id.clone(), staged.manifest, None, None, DecisionVisibility::unrestricted(), SubmitSeal::ReceiptOnly,
        Turn { attempt: Some(stranger.ticket.clone()), standing: Default::default() },
    ).await.unwrap_err();
    assert_eq!(refused.code, rtdb_tx::errors::RESERVATION_INVALID, "another principal's ticket is refused by home's book");
    assert!(charged(&writer, ShardId::HOME).await > 0 && charged(&writer, ShardId(1)).await > 0, "no owner settled a part of the refused publication");

    let own = Turn { attempt: Some(holder.ticket.clone()), standing: Default::default() };
    let (receipt, _) = writer.publish_publication_ordered(
        admission, id.clone(), staged.manifest, None, None, DecisionVisibility::unrestricted(), SubmitSeal::ReceiptOnly, own.clone(),
    ).await.expect("the holder's publication takes its turn");
    assert!(matches!(receipt.adapter, Some(Evidence::Applied { .. })), "{receipt:?}");
    assert_eq!((charged(&writer, ShardId::HOME).await, charged(&writer, ShardId(1)).await), (0, 0), "every owner settled its parts");
    assert_eq!(turns.check_turn([3; 32], &own).unwrap_err().code, rtdb_tx::errors::RESERVATION_INVALID,
        "the turn ended with the publication's receipt");
    let (replayed, _) = writer.publish_publication_ordered(
        admission, id, staged.manifest, None, None, DecisionVisibility::unrestricted(), SubmitSeal::ReceiptOnly, own,
    ).await.unwrap();
    assert!(replayed.replayed && replayed.basis == receipt.basis, "a retry answers the original receipt without asking the book");
}
