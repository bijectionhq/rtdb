//! Where a read goes at N > 1 (SHARD-v1 §4, §7): the shards owning the places a query touches. A scan of a placed
//! table is bounded to places by its `PLACE BY` predicates ([`scan_places`]); a scan no predicate bounds touches every
//! place, so the read goes to every shard. At N = 1 every read is home's.
//!
//! A read of several shards reads each shard's state as partitions of one database: a shard's
//! catalog may still hold rows of places it no longer owns, a split receiver every file of its giver's, so each
//! partition serves only the rows its shard owns.

use std::collections::BTreeSet;

use rtdb_format::log_record::shard::ShardId;
use rtdb_fold_persisted::meta::ShardPlacement;
use rtdb_keys::lineage::RowIids;
use rtdb_plan::{Relation, RelationNode};
use rtdb_value::id::{Place, TableRef};

use crate::identity::{IdentityParameters, scan_places};

/// The shards a read touches.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReadRoute {
    /// One shard's fresh read (`ShardReader::fresh`): every place the read touches is that shard's.
    One(ShardId),
    /// A fresh read across these shards (`fresh_across`), in shard order.
    Several(BTreeSet<ShardId>),
}

impl ReadRoute {
    /// The route of a read whose scans touch `scans`' places, `None` for a scan its predicates do not bound, by
    /// `placement`. A read with no scan, and every read of a database that never placed a table, is home's.
    pub fn of(scans: impl IntoIterator<Item = Option<BTreeSet<Place>>>, placement: &ShardPlacement) -> Self {
        if placement.is_absent() {
            return Self::One(ShardId::HOME);
        }
        let mut shards = BTreeSet::new();
        for places in scans {
            let Some(places) = places else {
                return Self::from_shards(every_shard(placement));
            };
            shards.extend(places.into_iter().map(|place| placement.owner(place).shard));
        }
        Self::from_shards(shards)
    }

    fn from_shards(shards: BTreeSet<ShardId>) -> Self {
        match shards.len() {
            0 => Self::One(ShardId::HOME),
            1 => Self::One(shards.into_iter().next().unwrap_or(ShardId::HOME)),
            _ => Self::Several(shards),
        }
    }

    /// The shards the read touches, in shard order.
    pub fn shards(&self) -> BTreeSet<ShardId> {
        match self {
            Self::One(shard) => BTreeSet::from([*shard]),
            Self::Several(shards) => shards.clone(),
        }
    }
}

/// Home and every shard that owns a range now.
fn every_shard(placement: &ShardPlacement) -> BTreeSet<ShardId> {
    std::iter::once(ShardId::HOME).chain(placement.shards().filter(|shard| !placement.ranges_of(*shard).is_empty())).collect()
}

/// The route of a planned read (SHARD-v1 §4): the places every scan of `relation` touches, the rows of each table keyed
/// as `rows_of` keys them, owned by the shards of `placement`.
pub fn read_route(
    relation: &Relation, parameters: &(impl IdentityParameters + ?Sized), rows_of: &dyn Fn(&TableRef) -> RowIids,
    placement: &ShardPlacement,
) -> ReadRoute {
    if placement.is_absent() {
        return ReadRoute::One(ShardId::HOME);
    }
    let mut scans = Vec::new();
    let mut pending = vec![relation];
    while let Some(relation) = pending.pop() {
        if let RelationNode::Scan(scan) = relation.node() {
            scans.push(scan_places(scan, parameters, &rows_of(&scan.table.name.table)));
        }
        pending.extend(relation.children().into_iter().map(|child| child.as_ref()));
    }
    ReadRoute::of(scans, placement)
}

#[cfg(test)]
mod tests {
    use rtdb_format::log_record::shard::PlaceRange;
    use rtdb_fold_persisted::meta::{FoldMeta, place_effect};

    use super::*;

    fn placement() -> ShardPlacement {
        let meta = FoldMeta::new([1; 16]);
        let meta = meta.apply(place_effect(&[PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }], ShardId(1), 1, 1)).unwrap();
        let meta = meta.apply(place_effect(&[PlaceRange::Prefixes { start: [0x80, 0, 0, 0], end: Some([0xc0, 0, 0, 0]) }], ShardId(2), 1, 2)).unwrap();
        meta.shard_placement().clone()
    }

    const ONE: Place = Place::At([0x50, 0, 0, 0]);
    const TWO: Place = Place::At([0x90, 0, 0, 0]);
    const UNPLACED: Place = Place::At([0x10, 0, 0, 0]);

    #[test]
    fn a_read_bounded_to_one_shard_s_places_goes_to_that_shard_alone() {
        let placement = placement();
        assert_eq!(ReadRoute::of([Some(BTreeSet::from([ONE]))], &placement), ReadRoute::One(ShardId(1)));
        assert_eq!(ReadRoute::of([Some(BTreeSet::from([UNPLACED, Place::Home]))], &placement), ReadRoute::One(ShardId::HOME),
            "a prefix no range covers is home's");
    }

    #[test]
    fn a_read_touching_places_of_several_shards_reads_across_them() {
        let placement = placement();
        assert_eq!(ReadRoute::of([Some(BTreeSet::from([ONE])), Some(BTreeSet::from([TWO, Place::Home]))], &placement),
            ReadRoute::Several(BTreeSet::from([ShardId::HOME, ShardId(1), ShardId(2)])));
    }

    #[test]
    fn a_scan_no_predicate_bounds_reads_every_shard() {
        let placement = placement();
        assert_eq!(ReadRoute::of([Some(BTreeSet::from([ONE])), None], &placement).shards(),
            BTreeSet::from([ShardId::HOME, ShardId(1), ShardId(2)]));
    }

    #[test]
    fn every_read_of_a_database_that_never_placed_a_table_is_home_s() {
        let absent = ShardPlacement::default();
        assert_eq!(ReadRoute::of([None, Some(BTreeSet::from([ONE]))], &absent), ReadRoute::One(ShardId::HOME));
        assert_eq!(ReadRoute::of([], &placement()), ReadRoute::One(ShardId::HOME));
    }
}
