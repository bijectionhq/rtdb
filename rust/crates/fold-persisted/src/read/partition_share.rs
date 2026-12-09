use rtdb_format::log_record::shard::ShardId;
use rtdb_value::id::{Iid, PlacementClass};

use crate::history::{PlacedRange, ShardPlacement};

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

#[cfg(test)]
mod tests {
    use rtdb_format::log_record::shard::PlaceRange;

    use crate::history::DbHead;

    use super::*;

    fn placement() -> ShardPlacement {
        let meta = DbHead::genesis([1; 16]);
        let place = |start, end, shard| rtdb_format::log_record::shard::ShardRecord::Place {
            places: vec![PlaceRange::Prefixes { start, end: Some(end) }], shard: ShardId(shard), epoch: 1, seat: None,
        };
        let meta = meta.fold_shard_record(&place([0x40, 0, 0, 0], [0x80, 0, 0, 0], 1), 1).unwrap();
        let meta = meta.fold_shard_record(&place([0x80, 0, 0, 0], [0xc0, 0, 0, 0], 2), 2).unwrap();
        meta.shard_placement().clone()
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
}
