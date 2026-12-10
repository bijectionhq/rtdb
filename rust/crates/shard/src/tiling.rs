//! The tiling check of a read over several owners (SHARD-v2 R57 §4).
//!
//! Every `Place` is one gated global at one version, so at any cut `owners_at(place, cut)` tiles the place's cell space: no
//! cell is owned by two shards and none by none. A read that conjoins several owners' signed answers (Coverage, a witness, a
//! pinned read) therefore asks each owner to **name the cell ranges it answers for at the cut**, and checks that the union
//! tiles the space the read covers with no gap and no overlap. An owner left out leaves a gap; an owner that answers for cells it
//! does not own, or for the same cell as another, leaves an overlap. Otherwise the read refuses
//! [`INCOMPLETE`](rtdb_writer::errors::INCOMPLETE) (`rtdb.shard/incomplete`), retryably.
//!
//! The check is judged against `owners_at` at the **pinned** cut, never an owner's head: the reader's placement map at the
//! cut says what each owner should name, and an owner whose own map is behind names other cells. Below the placement trail's
//! floor the map answers nothing, and the read refuses [`PLACEMENT_TRIMMED`](rtdb_fold_persisted::errors::PLACEMENT_TRIMMED).
//! Home names its gap ranges ([`ShardPlacement::cells_of_at`]), so a table-level read tiles all `2^64` cells; places that
//! collide on a prefix share the cell space, while their aggregates stay keyed by place name.

use rtdb_fold_persisted::history::ShardPlacement;
use rtdb_format::log_record::shard::ShardId;
use rtdb_value::{cell::{CellRange, Tiling}, error::{Anomaly, Result}};

/// The cell ranges one owner's signed answer names.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Answer {
    pub shard: ShardId,
    pub cells: Vec<CellRange>,
}

impl Answer {
    /// What `shard` names for itself at the cut `at` by its own placement map: every cell it owns by that map.
    pub fn named_by(own: &ShardPlacement, shard: ShardId, at: u64) -> Result<Self> {
        Ok(Self { shard, cells: own.cells_of_at(shard, at)? })
    }
}

/// Refuses, retryably, answers that do not tile `window` exactly at the pinned cut `at`, judged against `placement` (the
/// reader's own map): each owner must name exactly the cells of `window` it owns at `at`, and the named ranges together must
/// cover `window` once.
pub fn require_tiling(placement: &ShardPlacement, at: u64, window: &CellRange, answers: &[Answer]) -> Result<()> {
    let mut named = Vec::new();
    for answer in answers {
        let clip = |ranges: &[CellRange]| ranges.iter().filter_map(|range| range.intersect(window)).collect::<Vec<_>>();
        let expected = CellRange::coalesce(clip(&placement.cells_of_at(answer.shard, at)?));
        let claimed = clip(&answer.cells);
        if CellRange::coalesce(claimed.clone()) != expected {
            return Err(incomplete("An owner's answer names cells other than the ones it owns at the cut", Some(answer.shard)));
        }
        named.extend(claimed);
    }
    CellRange::tiles(&named, window).map_err(|fault| match fault {
        Tiling::Gap { at: cell } => incomplete("The owners' answers leave cells no owner answered for", None).with_context("cell", cell.into()),
        Tiling::Overlap { at: cell } => incomplete("Two owners' answers name one cell", None).with_context("cell", cell.into()),
        Tiling::Outside { at: cell } => incomplete("An owner's answer names cells outside the read", None).with_context("cell", cell.into()),
    })
}

/// Checks, for a read of `place` under the pinned cut `cut`, that the cells every pinned owner answers for tile the place's cell
/// space as `owners_at(place, cut)` gives it by the reader's map `reader` (SHARD-v2 R57 §4): what a ranked read and a pinned
/// read check before they conjoin or sum the owners' answers. A place of home (no cell space) is whole.
///
/// Each owner names its cells by the placement map its own pinned head holds, at the cut's version, and that answer is judged
/// against the reader's map at the same version: never substituted by it. An owner whose head has not folded every `Place` the
/// reader's map holds at or below the cut cannot name its cells at the cut (a giver that has not folded a `Place` still names
/// the cells it gave, and still holds a partial it may have handed), so the read refuses [`INCOMPLETE`](rtdb_writer::errors::INCOMPLETE),
/// retryably, rather than sum an answer the cut does not hold. An owner whose map stands above the cut answers from its trail.
pub fn require_cut_tiling(reader: &ShardPlacement, cut: &crate::pinned::PinnedCut, place: rtdb_value::id::Place) -> Result<()> {
    let Some(window) = place.cells() else { return Ok(()) };
    let at = cut.version().0;
    let answers = cut.parts().map(|part| Answer::at_cut(reader, part.head().meta.shard_placement(), part.shard(), at))
        .collect::<Result<Vec<_>>>()?;
    require_tiling(reader, at, &window, &answers)
}

impl Answer {
    /// What `shard` names at the pinned cut `at` by `own`, the placement map of its own pinned head: refused
    /// [`INCOMPLETE`](rtdb_writer::errors::INCOMPLETE), retryably, where `own` has not folded a `Place` that the reader's map
    /// `reader` holds at or below `at`. The reader's map never stands in for the owner's.
    pub fn at_cut(reader: &ShardPlacement, own: &ShardPlacement, shard: ShardId, at: u64) -> Result<Self> {
        if own.version() < at && reader.placed_between(own.version(), at) {
            return Err(incomplete("An owner's head has not folded a Place at or below the read's cut", Some(shard))
                .with_context("folded", own.version().into()).with_context("cut", at.into()));
        }
        Self::named_by(own, shard, at)
    }
}

fn incomplete(message: &str, shard: Option<ShardId>) -> Anomaly {
    let anomaly = Anomaly::from_code(rtdb_writer::errors::INCOMPLETE, message.to_owned());
    match shard {
        Some(shard) => anomaly.with_context("shard", shard.0.into()),
        None => anomaly,
    }
}

#[cfg(test)]
mod tests {
    use rtdb_format::log_record::shard::{PlaceRange, ShardRecord};
    use rtdb_value::{id::Place, schema::Schema};

    use super::*;

    fn cells(start: u64, end: Option<u64>) -> CellRange { CellRange { start, end } }

    /// Shard 1 owns the cells from the middle of place 3 up to the end of place 4, at version 10; home owns the rest.
    fn placement() -> ShardPlacement {
        ShardPlacement::default().fold_record(&ShardRecord::Place {
            places: vec![PlaceRange::Cells { start: (3u64 << 32 | 0x8000_0000).to_be_bytes(), end: Some((5u64 << 32).to_be_bytes()) }],
            shard: ShardId(1), epoch: 1, seat: None,
        }, 10).unwrap()
    }

    fn answers(placement: &ShardPlacement, at: u64, shards: &[u32]) -> Vec<Answer> {
        shards.iter().map(|shard| Answer::named_by(placement, ShardId(*shard), at).unwrap()).collect()
    }

    #[test]
    fn home_s_gap_ranges_and_the_owners_ranges_tile_every_cell() {
        let placement = placement();
        let home = Answer::named_by(&placement, ShardId::HOME, 10).unwrap();
        assert_eq!(home.cells, vec![cells(0, Some(3 << 32 | 0x8000_0000)), cells(5 << 32, None)], "home names the gaps around the owner's range");
        assert_eq!(require_tiling(&placement, 10, &CellRange::ALL, &answers(&placement, 10, &[0, 1])), Ok(()));
    }

    #[test]
    fn a_place_s_owners_tile_its_cell_space_and_an_owner_outside_it_names_nothing_inside() {
        let placement = placement();
        let window = Place::At([0, 0, 0, 3]).cells().unwrap();
        assert_eq!(require_tiling(&placement, 10, &window, &answers(&placement, 10, &[0, 1])), Ok(()));
        let untouched = Place::At([0, 0, 0, 9]).cells().unwrap();
        assert_eq!(require_tiling(&placement, 10, &untouched, &answers(&placement, 10, &[0])), Ok(()), "a place of one owner is tiled by it alone");
    }

    #[test]
    fn a_missing_owner_leaves_a_gap_and_the_read_refuses_incomplete() {
        let placement = placement();
        let window = Place::At([0, 0, 0, 3]).cells().unwrap();
        let refused = require_tiling(&placement, 10, &window, &answers(&placement, 10, &[0])).unwrap_err();
        assert_eq!(refused.code, rtdb_writer::errors::INCOMPLETE);
        let refused = require_tiling(&placement, 10, &CellRange::ALL, &answers(&placement, 10, &[1])).unwrap_err();
        assert_eq!(refused.code, rtdb_writer::errors::INCOMPLETE, "home's gaps are missing: no owner answered for them");
        assert_eq!(require_tiling(&placement, 10, &CellRange::ALL, &[]).unwrap_err().code, rtdb_writer::errors::INCOMPLETE, "no answer covers nothing");
    }

    #[test]
    fn two_owners_naming_one_cell_overlap_and_an_owner_naming_cells_it_does_not_own_is_refused() {
        let placement = placement();
        let window = Place::At([0, 0, 0, 3]).cells().unwrap();
        let mut overlapping = answers(&placement, 10, &[0, 1]);
        overlapping.extend(answers(&placement, 10, &[1]));
        assert_eq!(require_tiling(&placement, 10, &window, &overlapping).unwrap_err().code, rtdb_writer::errors::INCOMPLETE);
        let mut stretched = answers(&placement, 10, &[0, 1]);
        stretched[0].cells = vec![cells(0, None)];
        assert_eq!(require_tiling(&placement, 10, &window, &stretched).unwrap_err().code, rtdb_writer::errors::INCOMPLETE,
            "home names cells the owner holds");
    }

    #[test]
    fn the_check_is_judged_at_the_pinned_cut_and_refuses_a_cut_below_the_trail_floor() {
        let placement = placement();
        // Before the Place at version 10, home owned everything: an owner that already names its range answers for the future.
        let early = answers(&placement, 10, &[0, 1]);
        assert_eq!(require_tiling(&placement, 9, &CellRange::ALL, &early).unwrap_err().code, rtdb_writer::errors::INCOMPLETE,
            "owners that name the map of version 10 do not tile the map at 9");
        assert_eq!(require_tiling(&placement, 9, &CellRange::ALL, &answers(&placement, 9, &[0])), Ok(()));
        let restored = <ShardPlacement as Schema>::try_decode(&<ShardPlacement as Schema>::encode(&placement).unwrap()).unwrap();
        assert_eq!(require_tiling(&restored, 9, &CellRange::ALL, &early).unwrap_err().code, rtdb_fold_persisted::errors::PLACEMENT_TRIMMED,
            "a cut below the version a restored map stands at is refused PLACEMENT_TRIMMED");
    }

    /// Shard 1 gives the upper half of its range back to home at version 20: a split of place 4 between shard 1 and home.
    fn split_again(placement: &ShardPlacement) -> ShardPlacement {
        placement.fold_record(&ShardRecord::Place {
            places: vec![PlaceRange::Cells { start: (4u64 << 32 | 0x8000_0000).to_be_bytes(), end: Some((5u64 << 32).to_be_bytes()) }],
            shard: ShardId::HOME, epoch: 1, seat: None,
        }, 20).unwrap()
    }

    #[test]
    fn a_lagging_giver_is_judged_by_its_own_map_at_the_pinned_cut_and_refused_never_answered_for_by_the_reader() {
        let behind = placement();
        let reader = split_again(&behind);
        let window = Place::At([0, 0, 0, 4]).cells().unwrap();
        let refused = Answer::at_cut(&reader, &behind, ShardId(1), 20).unwrap_err();
        assert_eq!(refused.code, rtdb_writer::errors::INCOMPLETE, "the giver's head has not folded the Place at 20");
        let below = Answer::at_cut(&reader, &behind, ShardId(1), 19).unwrap();
        assert_eq!(below, Answer::named_by(&behind, ShardId(1), 19).unwrap(), "below the Place its own map is the cut's");
        let answers = [Answer::at_cut(&reader, &reader, ShardId::HOME, 20).unwrap(), Answer::at_cut(&reader, &reader, ShardId(1), 20).unwrap()];
        assert_eq!(require_tiling(&reader, 20, &window, &answers), Ok(()), "owners that folded the Place tile the split place");
    }

    #[test]
    fn a_witness_whose_owners_leave_a_tiling_gap_is_refused_incomplete() {
        // A witness over place 4 split between shard 1 and home at 20 whose parts came from shard 1 alone.
        let reader = split_again(&placement());
        let window = Place::At([0, 0, 0, 4]).cells().unwrap();
        let parts = [Answer::at_cut(&reader, &reader, ShardId(1), 20).unwrap()];
        let refused = require_tiling(&reader, 20, &window, &parts).unwrap_err();
        assert_eq!(refused.code, rtdb_writer::errors::INCOMPLETE);
        assert!(refused.message.as_deref().is_some_and(|message| message.contains("no owner answered")), "the refusal names the gap: {refused:?}");
    }
}
