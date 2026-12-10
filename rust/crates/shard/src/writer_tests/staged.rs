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
    writer.start_shards_with(NonZeroU32::new(2).unwrap()).await.unwrap();
    let admission = PublicationAdmission { writer: writer.writes().adapter_writer().await.unwrap(), grant: None };
    let id = PublicationId { database: LogId::of(DatabaseId(*DATABASE.as_bytes())), principal: [3; 32], key: vec![4; 16] };
    (WriterHandle::new(writer), admission, id)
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

/// SHARD-v2 R56 §5.1, §6: a Publish whose terminal part erases by unit is a scoped erase `Xact`, which only a database switched
/// to the scoped erase grants; before the switch-over it is refused before any owner is held, and every owner keeps its parts.
/// Guessed fixture: the terminal part's erase op, in a database that never switched.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_publish_that_erases_by_unit_before_the_switch_over_is_refused_and_settles_nothing() {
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
