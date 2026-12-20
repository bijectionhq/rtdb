use rtdb_domain::cell::CellRange;
use rtdb_value::{error::{Anomaly, Result}, id::{Iid, PlacementClass}};

use crate::history::DbHead;
use super::Suffix;

/// The top of the 64-bit cell space, the exclusive end of a range that reaches it.
const TOP: u128 = 1 << 64;

/// Check a historical partition in its recorded order, before coalescing masks.
/// Unlike CellRange::tiles, sorting here would erase evidence of a reordered stream.
/// The caller supplies the original extent independently of the candidate pieces.
pub fn covers(domain: CellRange, parts: impl IntoIterator<Item = CellRange>) -> bool {
    let mut next = u128::from(domain.start);
    let stop = domain.end_wide();
    if next >= stop { return false; }
    for part in parts {
        let end = part.end_wide();
        if u128::from(part.start) != next || end <= next || end > stop { return false; }
        next = end;
    }
    next == stop
}

/// Only the aligned log has a producer for historical ownership. Logical PlaceBy
/// columns do not change that authority. Retired admissions include inherited ones.
pub fn require_single_log_meta(meta: &DbHead) -> Result<()> {
    if meta.placed() {
        return Err(Anomaly::from_code(crate::errors::CROSS_SHARD, "Historical partition ownership is unavailable"));
    }
    Ok(())
}

/// A speculative suffix extends the row root on the same uninterrupted line.
/// A restore changes the masks even if its cap preserves the selected position.
/// The writer supplies the ordered staged writes, never an arbitrary owner list.
pub(super) fn require_extension(root: &DbHead, suffix: Suffix<'_>) -> Result<()> {
    require_single_log_meta(suffix.meta)?;
    suffix.meta.require_applied(root.head().basis)?;
    if suffix.meta.last_restore_marker() != root.last_restore_marker() {
        return Err(Anomaly::from_code(crate::errors::SUFFIX_CUT, "A staged read crosses a restore marker"));
    }
    let tip = suffix.meta.head();
    let matches = suffix.writes.last().is_some_and(|last| {
        let key = last.tx_key();
        u64::try_from(key.tx_id.0) == Ok(tip.basis.position()) && key.system_time == tip.system_time
    });
    if !matches || tip.basis.version() == root.head().basis.version() {
        return Err(Anomaly::from_code(crate::errors::SUFFIX_CUT, "The staged writes must end at the advancing fold tip"));
    }
    Ok(())
}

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

    #[test]
    fn coverage_preserves_order_multiplicity_and_the_last_cell() {
        let left = CellRange::new(0, Some(u64::MAX)).unwrap();
        let right = CellRange::new(u64::MAX, None).unwrap();
        let empty = CellRange { start: 0, end: Some(0) };
        assert!(covers(CellRange::ALL, [left, right]));
        assert!(covers(right, [right]));
        assert!(!covers(CellRange::ALL, []));
        assert!(!covers(CellRange::ALL, [left]));
        assert!(!covers(CellRange::ALL, [right, left]));
        assert!(!covers(CellRange::ALL, [left, left, right]));
        assert!(!covers(CellRange::ALL, [empty, left, right]));
        assert!(!covers(empty, []));
        assert!(!covers(left, [CellRange::ALL]));
        assert!(!covers(CellRange::ALL, [left, CellRange::new(42, None).unwrap()]));
        assert_eq!(PartitionShare::cells(u64::MAX, TOP).of_table(&PlacementClass::PlaceBy { column: "region".into() })
            .unwrap().unwrap().1, Iid([0xff; 16]));
    }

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
