//! Where a read goes at N > 1 (SHARD-v1 §4, §7): the shards owning the places a query touches. A scan of a placed
//! table is bounded to places by its `PLACE BY` predicates ([`scan_places`]); a scan no predicate bounds touches every
//! place, so the read goes to every shard. At N = 1 every read is home's.
//!
//! A read of several shards reads each shard's state as partitions of one database ([`PartitionShare`]): a shard's
//! catalog may still hold rows of places it no longer owns, a split receiver every file of its giver's, so each
//! partition serves only the rows its shard owns.

use std::collections::BTreeSet;

use rtdb_format::log_record::shard::ShardId;
use rtdb_fold_persisted::meta::{PlacedRange, ShardPlacement};
use rtdb_keys::lineage::RowIids;
use rtdb_plan::{Relation, RelationNode};
use rtdb_value::id::{Iid, Place, PlacementClass, TableRef};

/// The top of the four-byte prefix space, the exclusive end of a range that reaches it.
const TOP: u64 = 1 << 32;

/// The rows one partition of a read serves (SHARD-v1 §4, §7).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PartitionShare {
    /// Every row: the one partition of a database of one shard.
    Whole,
    /// One shard's rows: of a placed table, those whose iid lies in the inclusive range `placed`, and none where it is
    /// `None`; of a table placed at `Home`, every row where `home` holds, and none otherwise.
    Shard { placed: Option<(Iid, Iid)>, home: bool },
}

impl PartitionShare {
    /// What this partition reads of a table placed by `class`: `None` for no row, `Some(None)` for every row, and
    /// `Some(Some(range))` for the rows whose iids lie in the inclusive `range`.
    pub fn of_table(&self, class: &PlacementClass) -> Option<Option<(Iid, Iid)>> {
        match self {
            Self::Whole => Some(None),
            Self::Shard { home, .. } if class.is_home() => home.then_some(None),
            Self::Shard { placed, .. } => placed.map(Some),
        }
    }

    /// The partitions `shard`'s state is read as under `placement`: one per prefix range it owns, and, for home, one more
    /// for the tables placed at `Home`. Home owns every prefix no other shard's range covers; while no other shard owns
    /// one, home's state is read whole.
    pub fn shares_of(shard: ShardId, placement: &ShardPlacement) -> Vec<Self> {
        let others: Vec<(u64, u64)> = placement.shards().filter(|other| *other != ShardId::HOME)
            .flat_map(|other| placement.ranges_of(other))
            .filter_map(|range| match range {
                PlacedRange::Prefixes { start, end } => Some((u64::from(start), end.map_or(TOP, u64::from))),
                PlacedRange::Home => None,
            })
            .collect();
        if shard != ShardId::HOME {
            return placement.ranges_of(shard).into_iter().filter_map(|range| match range {
                PlacedRange::Prefixes { start, end } => Some(Self::prefixes(u64::from(start), end.map_or(TOP, u64::from))),
                PlacedRange::Home => None,
            }).collect();
        }
        if others.is_empty() {
            return vec![Self::Whole];
        }
        let mut owned = others;
        owned.sort_unstable();
        let mut gaps = Vec::new();
        let mut next = 0;
        for (start, end) in owned {
            if next < start {
                gaps.push(Self::prefixes(next, start));
            }
            next = next.max(end);
        }
        if next < TOP {
            gaps.push(Self::prefixes(next, TOP));
        }
        gaps.push(Self::Shard { placed: None, home: true });
        gaps
    }

    /// The share of the placed rows whose prefixes lie in `[start, end)`, `start < end <= 2^32`.
    fn prefixes(start: u64, end: u64) -> Self {
        let iid = |prefix: u64, fill: u8| {
            let mut bytes = [fill; 16];
            bytes[..4].copy_from_slice(&(prefix as u32).to_be_bytes());
            Iid(bytes)
        };
        Self::Shard { placed: Some((iid(start, 0), iid(end - 1, 0xff))), home: false }
    }
}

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

    fn iid(prefix: [u8; 4], fill: u8) -> Iid {
        let mut bytes = [fill; 16];
        bytes[..4].copy_from_slice(&prefix);
        Iid(bytes)
    }

    #[test]
    fn each_shard_s_partitions_serve_only_the_rows_it_owns() {
        let placement = placement();
        let placed = |start: [u8; 4], end: [u8; 4]| PartitionShare::Shard { placed: Some((iid(start, 0), iid(end, 0xff))), home: false };
        assert_eq!(PartitionShare::shares_of(ShardId(1), &placement), vec![placed([0x40, 0, 0, 0], [0x7f, 0xff, 0xff, 0xff])]);
        assert_eq!(PartitionShare::shares_of(ShardId::HOME, &placement), vec![
            placed([0, 0, 0, 0], [0x3f, 0xff, 0xff, 0xff]),
            placed([0xc0, 0, 0, 0], [0xff, 0xff, 0xff, 0xff]),
            PartitionShare::Shard { placed: None, home: true },
        ], "home owns every prefix no other shard's range covers, and every table placed at Home");
        assert_eq!(PartitionShare::shares_of(ShardId::HOME, &ShardPlacement::default()), vec![PartitionShare::Whole],
            "home alone is read whole");
    }

    #[test]
    fn a_partition_reads_a_home_table_only_at_home_and_a_placed_table_only_in_its_range() {
        let placed = PlacementClass::PlaceBy { column: "customer".into() };
        let range = (iid([0x40, 0, 0, 0], 0), iid([0x7f, 0xff, 0xff, 0xff], 0xff));
        let shard = PartitionShare::Shard { placed: Some(range), home: false };
        assert_eq!(shard.of_table(&PlacementClass::Home), None, "a shard's stale copy of a home table is never read");
        assert_eq!(shard.of_table(&placed), Some(Some(range)));
        let home = PartitionShare::Shard { placed: None, home: true };
        assert_eq!(home.of_table(&PlacementClass::Home), Some(None));
        assert_eq!(home.of_table(&placed), None);
        assert_eq!(PartitionShare::Whole.of_table(&placed), Some(None), "at N = 1 a partition reads every row");
    }

    #[test]
    fn every_read_of_a_database_that_never_placed_a_table_is_home_s() {
        let absent = ShardPlacement::default();
        assert_eq!(ReadRoute::of([None, Some(BTreeSet::from([ONE]))], &absent), ReadRoute::One(ShardId::HOME));
        assert_eq!(ReadRoute::of([], &placement()), ReadRoute::One(ShardId::HOME));
    }
}
