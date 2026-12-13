use std::collections::BTreeSet;

use rtdb_fold_persisted::history::DbHead;
use rtdb_format::log_record::shard::{PlaceRange, ShardId};
use rtdb_shard_proof::record::ShardRecord;
use rtdb_value::id::Place;

use crate::write::placement::HeadFold;

fn placement() -> DbHead {
    let meta = DbHead::genesis([1; 16]);
    let place = |start, end, shard| ShardRecord::Place {
        places: vec![PlaceRange::Prefixes { start, end: Some(end) }], shard: ShardId(shard), epoch: 1, seat: None,
    };
    let meta = meta.fold_shard_record(&place([0x40, 0, 0, 0], [0x80, 0, 0, 0], 1), 1).unwrap();
    meta.fold_shard_record(&place([0x80, 0, 0, 0], [0xc0, 0, 0, 0], 2), 2).unwrap()
}

const ONE: Place = Place::At([0x50, 0, 0, 0]);
const TWO: Place = Place::At([0x90, 0, 0, 0]);
const HOMED: Place = Place::At([0x10, 0, 0, 0]);

#[test]
fn bounded_reads_touch_only_the_shards_of_their_places() {
    let head = placement();
    let placement = head.placed_decide();
    assert_eq!(placement.read_shards(Some(&BTreeSet::from([ONE]))), BTreeSet::from([ShardId(1)]));
    assert_eq!(placement.read_shards(Some(&BTreeSet::from([HOMED, Place::Home]))), BTreeSet::from([ShardId::HOME]));
    assert_eq!(placement.read_shards(Some(&BTreeSet::from([ONE, TWO]))), BTreeSet::from([ShardId(1), ShardId(2)]));
}

#[test]
fn an_unbounded_read_includes_home_and_every_shard_with_a_range() {
    assert_eq!(placement().placed_decide().read_shards(None), BTreeSet::from([ShardId::HOME, ShardId(1), ShardId(2)]));
    assert_eq!(DbHead::genesis([1; 16]).placed_decide().read_shards(None), BTreeSet::from([ShardId::HOME]));
    assert_eq!(placement().placed_decide().read_shards(Some(&BTreeSet::new())), BTreeSet::from([ShardId::HOME]));
}

#[test]
fn the_first_place_anchors_a_write_across_shards() {
    let head = placement();
    let placement = head.placed_decide();
    let on_one = ONE;
    let home = Place::Home;
    assert_eq!(placement.anchor_write(Some(&BTreeSet::from([ONE, TWO]))), Some(on_one));
    assert_eq!(placement.anchor_write(Some(&BTreeSet::from([ONE, HOMED]))), Some(home));
    assert_eq!(placement.anchor_write(Some(&BTreeSet::from([HOMED]))), Some(home));
    assert_eq!(placement.anchor_write(Some(&BTreeSet::new())), None);
    assert_eq!(placement.anchor_write(None), Some(home));
}
