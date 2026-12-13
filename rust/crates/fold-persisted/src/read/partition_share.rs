use rtdb_value::coord::HOME_OWNER;
use rtdb_value::{error::Result, id::{Iid, PlacementClass}};


/// The top of the 64-bit cell space, the exclusive end of a range that reaches it.
const TOP: u128 = 1 << 64;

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


    /// The share of the placed rows whose cells lie in `[start, end)`, `start < end <= 2^64`: the iids from `start` followed
    /// by zeros to the iids of `end - 1` followed by ones.
    fn cells(start: u64, end: u128) -> Self {
        let iid = |cell: u64, fill: u8| {
            let mut bytes = [fill; 16];
            bytes[..8].copy_from_slice(&cell.to_be_bytes());
            Iid(bytes)
        };
        Self::Shard { placed: Some((iid(start, 0), iid((end - 1) as u64, 0xff))), home: false }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn iid(prefix: [u8; 4], fill: u8) -> Iid {
        let mut bytes = [fill; 16];
        bytes[..4].copy_from_slice(&prefix);
        Iid(bytes)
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
