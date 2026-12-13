use crate::write::placement::HeadFold;
use std::collections::BTreeSet;

use rtdb_fold_persisted::history::ShardPlacement;
use rtdb_format::log_record::shard::ShardId;
use rtdb_value::id::Place;

/// The writer that admits an operation and the place it coordinates from.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WriteRoute {
    pub shard: ShardId,
    pub anchor: Place,
}

/// Routes places against the database's captured placement.
pub struct Placement<'a> {
    ranges: &'a ShardPlacement,
}

impl<'a> Placement<'a> {
    pub fn new(ranges: &'a ShardPlacement) -> Self {
        Self { ranges }
    }

    /// An unbounded read touches every shard with a range and home.
    /// A read with no places still uses home for its catalog.
    pub fn read_shards(&self, places: Option<&BTreeSet<Place>>) -> BTreeSet<ShardId> {
        match places {
            None => std::iter::once(ShardId::HOME)
                .chain(self.ranges.shards().filter(|shard| !self.ranges.ranges_of(*shard).is_empty()))
                .collect(),
            Some(places) if places.is_empty() => BTreeSet::from([ShardId::HOME]),
            // Place-scoped: a place several shards own is read at each of them (SHARD-v2 R57 §3).
            Some(places) => places.iter().flat_map(|&place| self.ranges.owner_shards(place)).collect(),
        }
    }

    /// The first place's writer coordinates a bounded write. Home coordinates an unbounded write.
    pub fn anchor_write(&self, places: Option<&BTreeSet<Place>>) -> Option<WriteRoute> {
        let place = match places {
            Some(places) => *places.first()?,
            None => Place::Home,
        };
        // The coordinator is the owner of the anchor's first cell (SHARD-v2 R57 §3).
        let shard = self.ranges.owner(place.anchor_cell()).shard;
        let anchor = if shard == ShardId::HOME { Place::Home } else { place };
        Some(WriteRoute { shard, anchor })
    }
}

#[cfg(test)]
mod tests {
    use rtdb_fold_persisted::history::DbHead;
    use rtdb_format::log_record::shard::PlaceRange;
    use rtdb_shard_proof::record::ShardRecord;

    use super::*;

    fn placement() -> ShardPlacement {
        let meta = DbHead::genesis([1; 16]);
        let place = |start, end, shard| ShardRecord::Place {
            places: vec![PlaceRange::Prefixes { start, end: Some(end) }], shard: ShardId(shard), epoch: 1, seat: None,
        };
        let meta = meta.fold_shard_record(&place([0x40, 0, 0, 0], [0x80, 0, 0, 0], 1), 1).unwrap();
        let meta = meta.fold_shard_record(&place([0x80, 0, 0, 0], [0xc0, 0, 0, 0], 2), 2).unwrap();
        meta.shard_placement().clone()
    }

    const ONE: Place = Place::At([0x50, 0, 0, 0]);
    const TWO: Place = Place::At([0x90, 0, 0, 0]);
    const HOMED: Place = Place::At([0x10, 0, 0, 0]);

    #[test]
    fn bounded_reads_touch_only_the_shards_of_their_places() {
        let ranges = placement();
        let placement = Placement::new(&ranges);
        assert_eq!(placement.read_shards(Some(&BTreeSet::from([ONE]))), BTreeSet::from([ShardId(1)]));
        assert_eq!(placement.read_shards(Some(&BTreeSet::from([HOMED, Place::Home]))), BTreeSet::from([ShardId::HOME]));
        assert_eq!(placement.read_shards(Some(&BTreeSet::from([ONE, TWO]))), BTreeSet::from([ShardId(1), ShardId(2)]));
    }

    #[test]
    fn an_unbounded_read_includes_home_and_every_shard_with_a_range() {
        assert_eq!(Placement::new(&placement()).read_shards(None), BTreeSet::from([ShardId::HOME, ShardId(1), ShardId(2)]));
        assert_eq!(Placement::new(&ShardPlacement::default()).read_shards(None), BTreeSet::from([ShardId::HOME]));
        assert_eq!(Placement::new(&placement()).read_shards(Some(&BTreeSet::new())), BTreeSet::from([ShardId::HOME]));
    }

    #[test]
    fn the_first_place_anchors_a_write_across_shards() {
        let ranges = placement();
        let placement = Placement::new(&ranges);
        let on_one = WriteRoute { shard: ShardId(1), anchor: ONE };
        let home = WriteRoute { shard: ShardId::HOME, anchor: Place::Home };
        assert_eq!(placement.anchor_write(Some(&BTreeSet::from([ONE, TWO]))), Some(on_one));
        assert_eq!(placement.anchor_write(Some(&BTreeSet::from([ONE, HOMED]))), Some(home));
        assert_eq!(placement.anchor_write(Some(&BTreeSet::from([HOMED]))), Some(home));
        assert_eq!(placement.anchor_write(Some(&BTreeSet::new())), None);
        assert_eq!(placement.anchor_write(None), Some(home));
    }
}
