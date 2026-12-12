//! R87 X.28 Z3. Coordinate a placed history floor using the owners' retained batch rows.

use std::{collections::BTreeSet, sync::Arc};

use rtdb_fold_persisted::{
    catalog::{ShardRoot, catalog_id, root_name},
    head::HeadState, history::{DbHead, RaisedFloor},
    placed_roots::retained::RegisteredRetainedRoot,
    persisted::{batch_at, batch_written_at, recorded_batch},
};
use rtdb_format::log_record::shard::ShardId;
use rtdb_tx::floor::{FloorClamp, FloorHolder};
use rtdb_unit_store::{cache::BufferPool, reclaim_ledger::CollectionRecords};
use rtdb_value::{coord::Version, error::{Anomaly, Result}, object::ObjectRef, timestamp::Timestamp};

use super::{Sharded, invalid, restore::surviving};
use crate::multi::registered_roots::RegisteredHomeRoot;

#[derive(Debug, PartialEq, Eq)]
pub(super) enum FloorAdvance {
    Unchanged(Version),
    Raised(RaisedFloor),
}

impl FloorAdvance {
    fn position(&self) -> Version {
        match self {
            Self::Unchanged(at) => *at,
            Self::Raised(floor) => Version(floor.position),
        }
    }
}

impl Sharded {
    /// Once the cutover starts, every ordinary raise computes the same normal form as loss recovery.
    pub(crate) async fn select_placed_floor(
        &self, requested: Version, clamp: Option<FloorClamp>, buffers: &Arc<BufferPool>,
    ) -> Result<Option<(Version, Option<Timestamp>, Option<FloorClamp>)>> {
        let placement = self.home.placement();
        let Some((marker, _)) = placement.xact_cutover() else { return Ok(None) };
        let home = self.home_head().ok_or_else(|| invalid("Home's writer runs while shards do"))?;
        let old = home.meta.raised_floor().map(|floor| Version(floor.position));
        let mut heads = Vec::new();
        if clamp.map_or(requested, |held| Version(held.at).min(requested)) > old.unwrap_or(Version(0)) {
            let owners: BTreeSet<_> = placement.independent_streams().map(|(shard, _)| shard).collect();
            heads.extend(self.live_fork_heads(&owners, buffers).await?.into_iter().map(|(_, head)| head));
            for (database, merged) in placement.merged_streams() {
                if merged.ended().is_none() || !super::retention::giver_batch_times_needed(&merged, Some(marker), old) {
                    continue;
                }
                let shard = merged.shard();
                let root = self.giver_batch_root(&home, shard, database).await?;
                let log = self.own.reader(database).await?;
                let (head, _, _) = crate::multi::remote::peers::fold_participant(
                    &home, self.log.as_ref(), log.as_ref(), shard, &root, Version(merged.place()), &self.memory, buffers,
                ).await?;
                heads.push(head);
            }
        }
        let first = self.home.first_unsettled_xact();
        let (advance, clamp) = select_raise(&home.meta, &heads, buffers, requested, clamp, first).await?;
        let time = match advance {
            FloorAdvance::Raised(floor) => Some(floor.time),
            FloorAdvance::Unchanged(_) => None,
        };
        Ok(Some((advance.position(), time, clamp)))
    }

    async fn giver_batch_root(&self, home: &HeadState, shard: ShardId, database: uuid::Uuid) -> Result<ShardRoot> {
        let store = self.flush.units();
        if let Some(registered) = RegisteredRetainedRoot::newest_published(store, database).await? {
            let (_, image) = registered.image(store).await?;
            let root = image.root_publish;
            return Ok(ShardRoot { shard, places: Vec::new(), frontier: root.frontier, through: root.through,
                root: ObjectRef { name: root_name(catalog_id(self.database, shard), root.through), digest: root.root } });
        }
        // A giver may have merged before taking its first trim checkpoint. Its former Home listing still names its base.
        if let Some(inventory) = CollectionRecords::new(store).read_root_register(self.database).await? {
            let mut candidates: Vec<_> = inventory.root_published().collect();
            candidates.sort_unstable_by(|a, b| b.cmp(a));
            for (through, digest) in candidates {
                let registered = RegisteredRetainedRoot::require(store, self.database, logkeeper_contract::Lsn(through), digest).await?;
                let listed = RegisteredHomeRoot::open(home.catalog(), registered).await?;
                if let Some(owner) = listed.owner_in(shard, database)? {
                    return Ok(owner.root().clone());
                }
            }
        }
        Err(Anomaly::from_code(rtdb_fold_persisted::errors::BASIS_UNRETAINED,
            "The placed floor needs the retained batch times of a merged owner").with_context("shard", shard.0.into()))
    }
}

/// The caller supplies the batch views of every installed owner and retained merged giver.
/// Apply the ordinary clamp, the open-Xact cap, then the cut normaliser.
pub(super) async fn select_raise(
    home: &DbHead, heads: &[HeadState], buffers: &Arc<BufferPool>, requested: Version,
    mut clamp: Option<FloorClamp>, first_unsettled: Option<(Version, ShardId)>,
) -> Result<(FloorAdvance, Option<FloorClamp>)> {
    clamp = clamp.filter(|held| held.at < requested.0);
    let mut target = clamp.map_or(requested, |held| Version(held.at));
    if let Some((v, coordinator)) = first_unsettled {
        let cap = Version(v.0.saturating_sub(1));
        if cap < target {
            target = cap;
            clamp = Some(FloorClamp {
                holder: FloorHolder::OpenXact,
                at: cap.0,
                shard: (coordinator != ShardId::HOME).then_some(coordinator.0),
            });
        }
    }
    let floor = normalise_raise(home, heads, buffers, target).await?;
    let raised_to = floor.position();
    if raised_to < target {
        clamp = Some(FloorClamp { holder: FloorHolder::TieGroup, at: raised_to.0, shard: None });
    }
    Ok((floor, clamp))
}

/// Only raises use this downward normalisation. The cutover has its own minimum target.
async fn normalise_raise(
    home: &DbHead, heads: &[HeadState], buffers: &Arc<BufferPool>, mut cut: Version,
) -> Result<FloorAdvance> {
    let old = home.raised_floor().map_or(Version(0), |floor| Version(floor.position));
    while cut > old {
        let time = recorded_line_time(heads, buffers, cut).await?.ok_or_else(|| Anomaly::from_code(
            rtdb_fold_persisted::errors::BASIS_UNRETAINED, "The placed floor cut has no retained batch time",
        ))?;
        let snapped = snap_ties(heads, buffers, cut, time).await?;
        let surviving = surviving(home, snapped);
        if surviving == cut {
            return Ok(FloorAdvance::Raised(RaisedFloor { position: cut.0, time }));
        }
        cut = surviving;
    }
    Ok(FloorAdvance::Unchanged(cut))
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
        let at = |version| normalise_raise(&heads[0].meta, &heads, &buffers, Version(version));
        assert_eq!(at(5).await.unwrap(), FloorAdvance::Raised(RaisedFloor { position: 3, time: Timestamp(10) }));
        assert_eq!(at(12).await.unwrap().position(), Version(12));
    }

    #[tokio::test]
    async fn floor_receipt_names_the_binding_xact_or_tie_group_clamp() {
        let buffers = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
        let heads = [owner(&[(2, 10), (4, 20), (12, 40)]), owner(&[(7, 20), (15, 50)])];
        let select = |v, coordinator| select_raise(&heads[0].meta, &heads, &buffers, Version(12),
            Some(FloorClamp { holder: FloorHolder::PinnedCut, at: 10, shard: Some(3) }), Some((Version(v), coordinator)));
        let (floor, clamp) = select(9, ShardId(1)).await.unwrap();
        assert_eq!(floor.position(), Version(8));
        assert_eq!(clamp, Some(FloorClamp { holder: FloorHolder::OpenXact, at: 8, shard: Some(1) }));
        let (floor, clamp) = select(6, ShardId(1)).await.unwrap();
        assert_eq!(floor.position(), Version(3));
        assert_eq!(clamp, Some(FloorClamp { holder: FloorHolder::TieGroup, at: 3, shard: None }));
        let (floor, clamp) = select(1, ShardId::HOME).await.unwrap();
        assert_eq!(floor, FloorAdvance::Unchanged(Version(0)));
        assert_eq!(clamp, Some(FloorClamp { holder: FloorHolder::OpenXact, at: 0, shard: None }));
    }

    #[tokio::test]
    async fn cutover_floor_reaches_the_last_real_batch_of_the_markers_time_group() {
        let buffers = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
        let heads = [owner(&[(2, 10), (4, 20), (12, 40)]), owner(&[(7, 20), (15, 50)])];
        let floor = cutover_minimum(&heads[0].meta, &heads, &buffers, Version(4), Timestamp(20)).await.unwrap();
        assert_eq!(floor, RaisedFloor { position: 7, time: Timestamp(20) });
    }

    #[tokio::test]
    async fn floor_selection_can_clamp_without_reading_retired_batch_rows() {
        use rtdb_fold_persisted::sections::HistoryFloorRaised;
        use rtdb_value::schema::Framed;

        let buffers = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
        let head = owner(&[(7, 21), (12, 40)]);
        let section = Framed::encode(&HistoryFloorRaised { position: Version(7), time: 21 }).unwrap().into_untyped();
        let home = head.meta.fold_control(&section, 12).unwrap();
        let (advance, clamp) = select_raise(&home, &[], &buffers, Version(9), None, Some((Version(8), ShardId(1))))
            .await.unwrap();
        assert_eq!(advance, FloorAdvance::Unchanged(Version(7)));
        assert_eq!(clamp, Some(FloorClamp { holder: FloorHolder::OpenXact, at: 7, shard: Some(1) }));
    }
}
