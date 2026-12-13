//! Placement of staged parts (SHARD-v2 R37, R57 §7).

use crate::shard_placement::ShardPlacement;
use crate::write::placement::PlacementFold;
use std::collections::BTreeSet;

use rtdb_fold_persisted::history::{PlacedRange};
use rtdb_format::log_record::shard::ShardId;
use rtdb_tx::publication::PartCell;
use rtdb_value::cell::Cell;

/// The shard a part staged at `cell` is staged at (SHARD-v2 R37, R57 §7): the owner of its span's first cell, home for a part
/// at the home cell. A Stage, a replacement and an Abandon of the part are ordered there.
pub fn part_custodian(placement: &ShardPlacement, cell: PartCell) -> ShardId {
    placement.owner(part_anchor_cell(cell)).shard
}

/// The cell a part staged at `cell` is held at: its span's first cell, the home cell for a part at the home cell. Its custodian
/// owns it, and a protected part's units register its place there (SHARD-v2 R37, §5.1 K3).
pub(crate) fn part_anchor_cell(cell: PartCell) -> Cell {
    match cell.cells() {
        None => Cell::Home,
        Some(span) => Cell::At(span.start),
    }
}

/// Every shard that owns a cell of a part staged at `cell` (SHARD-v2 R57 §2): the owners its rows land at when it is published,
/// and the owners a `Place` of any of its cells may hand it to. Home alone for a part at the home cell.
pub fn part_owners(placement: &ShardPlacement, cell: PartCell) -> BTreeSet<ShardId> {
    match cell.cells() {
        None => BTreeSet::from([placement.owner(Cell::Home).shard]),
        Some(span) => placement.range_owners(&PlacedRange::of_cells(span.start, span.end_wide())),
    }
}

#[cfg(test)]
mod tests {
    use rtdb_format::log_record::shard::PlaceRange;
    use rtdb_shard_proof::record::ShardRecord;

    use super::*;

    /// A map giving cells `[100, 200)` to shard 1 and `[200, 300)` to shard 2, home keeping the rest. Guessed fixture (unrun).
    fn placement() -> ShardPlacement {
        let place = |start: u64, end: u64, shard: u32| ShardRecord::Place {
            places: vec![PlaceRange::Cells { start: start.to_be_bytes(), end: Some(end.to_be_bytes()) }],
            shard: ShardId(shard), epoch: 1, seat: None,
        };
        ShardPlacement::default().fold_record(&place(100, 200, 1), 10).unwrap().fold_record(&place(200, 300, 2), 20).unwrap()
    }

    fn span(start: u64, last: u64) -> PartCell {
        PartCell::range(rtdb_value::cell::CellRange::new(start, Some(last + 1)).unwrap()).unwrap()
    }

    #[test]
    fn a_part_is_staged_at_the_owner_of_its_first_cell_and_reaches_every_owner_of_its_span() {
        let placement = placement();
        assert_eq!(part_custodian(&placement, PartCell::HOME), ShardId::HOME);
        assert_eq!(part_custodian(&placement, PartCell::at(Cell::At(150))), ShardId(1));
        assert_eq!(part_custodian(&placement, span(150, 250)), ShardId(1));
        assert_eq!(part_custodian(&placement, span(50, 150)), ShardId::HOME);
        assert_eq!(part_owners(&placement, span(150, 250)), BTreeSet::from([ShardId(1), ShardId(2)]));
        assert_eq!(part_owners(&placement, span(50, 120)), BTreeSet::from([ShardId::HOME, ShardId(1)]));
        assert_eq!(part_owners(&placement, PartCell::HOME), BTreeSet::from([ShardId::HOME]));
    }
}
