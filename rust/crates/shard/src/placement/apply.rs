use crate::write::placement::HeadFold;
use crate::HeadPlacement as _;
use std::sync::Arc;

use rtdb_format::log_record::shard::ShardId;
use rtdb_shard_proof::record::ShardRecord;
use rtdb_value::error::Result;

/// Folds the SHARD-v1 `Place` record `place` at `version` into the placement map, then, at home or at a shard that
/// still holds ranges, recounts the census over the shard's own ranges. The cut is unchanged.
pub(crate) fn fold_place(
    state: &mut rtdb_tx::transact::TransactState, place: &ShardRecord, version: u64, own: ShardId,
) -> Result<()> {
    let head = state.head();

    // A `Place` that gives home cells another shard owned is a merge (SHARD-v2 R60 P1 §3): home's catalog holds it
    // pending, with the cells it moves, from the `Place` until its `Adopted` composes it. Only home's catalog does.
    let moved = match place {
        ShardRecord::Place { places, shard: ShardId::HOME, .. } if own == ShardId::HOME => {
            let placement = head.meta.shard_placement();
            let given = rtdb_value::cell::CellMask::of(places.iter()
                .filter_map(|range| rtdb_fold_persisted::history::PlacedRange::from(range).cells()));
            given.minus(&rtdb_value::cell::CellMask::of(placement.cells_of_at(ShardId::HOME, placement.version())?))
        }
        _ => rtdb_value::cell::CellMask::default(),
    };
    // R79 §3.1: the first `Place` finds the tables declared placed before it, so its trail leaf commits to them.
    let seeded = if head.meta.shard_placement().mark_fold_state().placed_from() == 0 {
        let placement = head.meta.shard_placement().with_placed_tables(head.placed_table_oids(), version);
        head.meta.with_shard_placement(placement)
    } else {
        head.meta.as_ref().clone()
    };
    let meta = seeded.fold_shard_record(place, version)?;
    let head = head.clone().with_meta(Arc::new(meta)).with_pending_merge(rtdb_value::coord::Version(version), moved);
    // The retiring giver still supplies its root to the merge.
    let head = if own == ShardId::HOME || !head.meta.shard_placement().ranges_of(own).is_empty() {
        head.census_for_shard(own)?
    } else {
        head
    };
    state.rebase(head)
}
