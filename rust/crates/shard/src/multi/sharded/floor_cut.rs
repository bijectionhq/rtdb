//! R87 X.28 Z3. Coordinate a placed history floor using the owners' retained batch rows.

use std::sync::Arc;

use rtdb_fold_persisted::{
    head::HeadState, history::{DbHead, RaisedFloor},
    persisted::{batch_at, batch_written_at, recorded_batch},
};
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{coord::Version, error::{Anomaly, Result}, timestamp::Timestamp};

use super::restore::surviving;

/// The caller supplies the persisted views of every installed owner and retained merged giver.
/// Only raises use this downward normalisation. The cutover has its own minimum target.
pub(super) async fn normalise_raise(
    home: &DbHead, heads: &[HeadState], buffers: &Arc<BufferPool>, requested: Version,
    first_unsettled: Option<Version>,
) -> Result<Option<RaisedFloor>> {
    let old = home.raised_floor().map_or(Version(0), |floor| Version(floor.position));
    let mut cut = requested.min(first_unsettled.map_or(requested, |v| Version(v.0.saturating_sub(1))));
    while cut > old {
        let Some(time) = recorded_line_time(heads, buffers, cut).await? else { return Ok(None) };
        let snapped = snap_ties(heads, buffers, cut, time).await?;
        let surviving = surviving(home, snapped);
        if surviving == cut {
            return Ok(Some(RaisedFloor { position: cut.0, time }));
        }
        cut = surviving;
    }
    if cut < old && requested >= old {
        return Err(Anomaly::from_code(crate::errors::LOSS_CUT_BELOW_FLOOR,
            "The placed floor's predecessor is below the retained history floor")
            .with_context("cut", cut.0.to_string().into())
            .with_context("floor", old.0.to_string().into()));
    }
    Ok(None)
}

/// The first fixed point at or above a new cutover marker.
/// A checked open holds client admission while establishing the marker's time group.
pub(super) async fn cutover_minimum(
    home: &DbHead, heads: &[HeadState], buffers: &Arc<BufferPool>, marker: Version, time: Timestamp,
) -> Result<RaisedFloor> {
    let mut minimum = marker;
    for head in heads {
        if let Some(version) = last_batch_at_time(head, buffers, time).await? {
            minimum = minimum.max(version);
        }
    }
    if surviving(home, minimum) != minimum {
        return Err(Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED,
            "The cutover marker's time group crosses an undone interval"));
    }
    Ok(RaisedFloor { position: minimum.0, time })
}

async fn recorded_line_time(
    heads: &[HeadState], buffers: &Arc<BufferPool>, cut: Version,
) -> Result<Option<Timestamp>> {
    let mut time = None;
    for head in heads {
        if let Some((_, at)) = recorded_batch(head, buffers, cut).await? {
            time = Some(time.map_or(at, |last: Timestamp| last.max(at)));
        }
    }
    Ok(time)
}

/// A shard's time selector can return a version in a gap.
/// Check the actual batch at that upper bound before using it as evidence of a tie.
async fn snap_ties(
    heads: &[HeadState], buffers: &Arc<BufferPool>, cut: Version, time: Timestamp,
) -> Result<Version> {
    let mut ends_after_cut = false;
    let mut starts = Vec::new();
    for head in heads {
        if let Some(version) = last_batch_at_time(head, buffers, time).await? {
            ends_after_cut |= version > cut;
            starts.push(head);
        }
    }
    if !ends_after_cut {
        return Ok(cut);
    }
    let mut first = cut;
    for head in starts {
        first = first.min(batch_written_at(head, buffers, time).await?);
    }
    Ok(Version(first.0.saturating_sub(1)))
}

async fn last_batch_at_time(head: &HeadState, buffers: &Arc<BufferPool>, time: Timestamp) -> Result<Option<Version>> {
    let upper = batch_at(head, buffers, time).await?;
    let row = recorded_batch(head, buffers, upper).await?;
    Ok(row.and_then(|(version, recorded)| (recorded == time).then_some(version)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_fold_persisted::{PartitionState, catalog::PageCache, live::TransactionBuffer};
    use rtdb_value::{coord::{Cut, SpaceId, TimedCut}, position::{TransactionKey, TxId}};

    fn owner(batches: &[(i64, i64)]) -> HeadState {
        let memory = MemoryBudget::new(1 << 20);
        let keys = rtdb_keys::memory::lineage_keys();
        let state = PartitionState::empty(Default::default(), keys.clone()).unwrap();
        for &(version, time) in batches {
            let tx = TransactionKey { tx_id: TxId(version), system_time: Timestamp(time) };
            let buffer = TransactionBuffer::new(state.snapshot(), tx, Arc::clone(&memory)).unwrap();
            state.apply(&buffer.stage().unwrap()).unwrap();
        }
        let database = [1; 16];
        let &(last, time) = batches.last().unwrap();
        let meta = DbHead::genesis(database).advance(TimedCut {
            basis: Cut::new(database, last.try_into().unwrap()), system_time: Timestamp(time),
        }).unwrap();
        HeadState::empty(
            SpaceId([1; 32]), meta, &rtdb_unit_store::memory::writer(), PageCache::new(memory), Default::default(), keys,
        ).with_snapshot(state.snapshot())
    }

    #[tokio::test]
    async fn a_floor_skips_a_cross_owner_tie_but_does_not_treat_a_sparse_owner_as_tied() {
        let buffers = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
        let heads = [owner(&[(2, 10), (4, 20), (12, 40)]), owner(&[(7, 20), (15, 50)])];
        let at = |version, first_unsettled| normalise_raise(&heads[0].meta, &heads, &buffers, Version(version), first_unsettled);
        let floor = at(5, None).await.unwrap().unwrap();
        assert_eq!((floor.position, floor.time), (3, Timestamp(10)));
        assert_eq!(at(12, None).await.unwrap().unwrap().position, 12);
        assert_eq!(at(12, Some(Version(6))).await.unwrap().unwrap().position, 3);
    }

    #[tokio::test]
    async fn cutover_floor_reaches_the_last_real_batch_of_the_markers_time_group() {
        let buffers = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
        let heads = [owner(&[(2, 10), (4, 20), (12, 40)]), owner(&[(7, 20), (15, 50)])];
        let floor = cutover_minimum(&heads[0].meta, &heads, &buffers, Version(4), Timestamp(20)).await.unwrap();
        assert_eq!(floor, RaisedFloor { position: 7, time: Timestamp(20) });
    }
}
