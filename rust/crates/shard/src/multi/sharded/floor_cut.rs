//! R87 X.28 Z3. Coordinate a placed history floor using the owners' retained batch rows.

use crate::HeadPlacement as _;
use crate::write::placement::HeadFold;
use std::{collections::BTreeSet, sync::Arc};

use rtdb_fold_persisted::{
    catalog::{ShardRoot, catalog_id, root_name},
    head::HeadState, history::{DbHead, RaisedFloor}, sections::HistoryFloorRaised,
    durable_roots::retained::RegisteredRetainedRoot,
    persisted::{batch_at, batch_written_at, recorded_batch},
};
use rtdb_format::log_record::shard::ShardId;
use rtdb_log::DatabaseLog;
use rtdb_log::restorable_floor::RestorableFloor;
use rtdb_tx::floor::{FloorClamp, FloorHolder, FloorRaise};
use rtdb_unit_store::{cache::BufferPool, reclaim_ledger::CollectionRecords};
use rtdb_value::{coord::Version, error::{Anomaly, Result}, object::ObjectRef, timestamp::Timestamp};
use rtdb_writer::{WriterCore, runtime::LifecycleStream};
use rtdb_log::no_writer;
use crate::SectionSource;

use super::{Sharded, invalid, restore::surviving};
use crate::multi::registered_roots::RegisteredHomeRoot;
use crate::multi::xacts::cutover::{OpenMode, floor::{CutoverFloor, FloorOpen}};

/// Resolves the history boundary of the selected reader prefix without raising or publishing anything.
pub(crate) async fn read_only_floor(core: &WriterCore, log: &DatabaseLog) -> Result<Option<Version>> {
    let home = core.durable_transactions().head();
    let placement = home.meta.shard_placement();
    let Some((marker, time)) = placement.xact_cutover() else { return Ok(None) };
    if let Some(floor) = home.meta.raised_floor().filter(|floor| floor.position >= marker.0) {
        return Ok(Some(Version(floor.position)));
    }
    let owners: Vec<_> = placement.independent_streams().map(|(shard, stream)| (shard, stream.database())).collect();
    let buffers = core.buffers();
    let mut heads = vec![home.clone()];
    if !owners.is_empty() {
        use crate::multi::{home::ships_to_shards, own::own_db::LogShardDatabases};
        use crate::owner::home::log::{HomeLog, SegmentHomeLog};
        use crate::{CommittedFrame, GlobalRecord};
        use rtdb_tx::transact::TransactState;
        use rtdb_value::coord::WriterEpoch;

        let databases = LogShardDatabases::over_reader(core, log.clone())?;
        let end = core.state().head;
        let retained = databases.cutover_prefix(log.clone(), end).await?;
        let home_log = SegmentHomeLog::new(retained, Arc::clone(core.unit_store()), WriterEpoch(0), end)?;
        let home_frames = home_log.stream_end_at(ShardId::HOME, Version(0), end).await?;
        let globals: Vec<_> = home_frames.into_iter()
            .filter(|frame| ships_to_shards(&frame.record, &frame.sections))
            .map(|frame| GlobalRecord { version: frame.version, record: frame.record, sections: frame.sections }).collect();
        let memory = &core.options().memory;
        for (shard, database) in owners {
            let listed = home.catalog().shard_roots().iter().find(|root| root.shard == shard)
                .ok_or_else(|| Anomaly::from_code(crate::errors::SHARD_EXACT_ROOT_MISSING,
                    "The checked reader lacks an owner's listed root").with_context("shard", shard.0.into()))?;
            let root = home.shard_root_head(listed, &crate::PlacedHead).await?;
            let owner = databases.log_of(database).await?;
            let end = databases.owner_cutover_end(&owner).await?;
            let retained = databases.cutover_prefix(owner, end).await?;
            let (first, entries) = retained.read_retained(end, |at, bytes| crate::write::records::decode_placed(&retained, at, bytes)).await?;
            if first.0 > listed.through.0.saturating_add(1) {
                return Err(Anomaly::from_code(rtdb_fold_persisted::errors::BASIS_UNRETAINED,
                    "The checked reader's owner root no longer covers the retained suffix").with_context("shard", shard.0.into()));
            }
            let mut frames = Vec::new();
            for frame in entries {
                let entry = frame.entry;
                let version = entry.coordinates.version(frame.at)?;
                if crate::stream_shard(entry.coordinates.stream) == Some(shard) && version > listed.frontier {
                    frames.push(CommittedFrame { version, lsn: frame.at, record: entry.record, sections: entry.sections });
                }
            }
            let through = frames.last().map_or(listed.frontier, |frame| frame.version.max(listed.frontier));
            let later_globals: Vec<_> = globals.iter().filter(|global| global.version > listed.frontier).cloned().collect();
            let mut state = crate::write::receipt::placed_state(root, Arc::clone(memory));
            crate::fold_exact(&mut state, &buffers, &frames, &later_globals, through, shard).await?;
            heads.push(state.head().clone());
        }
    }
    let minimum = cutover_minimum(&home.meta, &heads, &buffers, marker, time).await?;
    Ok(Some(Version(minimum.position)))
}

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
    pub(super) async fn raise_ordered_floor(&mut self, core: &mut dyn LifecycleStream, requested: Version) -> Result<FloorRaise> {
        self.rest().await?;
        let head = self.home_head().ok_or_else(no_writer)?;
        if requested > head.cut().basis.version() {
            return Err(Anomaly::from_code(rtdb_writer::errors::FLOOR_PAST_HEAD, "A history floor is raised to a batch at or below the head"));
        }
        // Each shard clamps by its own holds: home by its pins, scoped holds, pinned cuts and fork pins, every other shard
        // by its read pins. One version line, so the clamps compare as they are, and the lowest is where the raise goes.
        let mut clamp = core.floor_clamp(&head, self.pinned_floor_time(ShardId::HOME)).await?;
        for (shard, at) in self.shard_pins() {
            if clamp.is_none_or(|held| at < Version(held.at)) {
                clamp = Some(FloorClamp { holder: FloorHolder::PinnedCut, at: at.0, shard: Some(shard.0) });
            }
        }
        // SHARD-v2 R60 RC5: no raise passes an owner's durable root, which a declared loss of that owner may cut back to.
        if let Some((shard, at)) = self.owner_root_floor(requested).await?
            && clamp.is_none_or(|held| at < Version(held.at))
        {
            clamp = Some(FloorClamp { holder: FloorHolder::OwnerRoot, at: at.0, shard: (shard != ShardId::HOME).then_some(shard.0) });
        }
        let buffers = core.buffers();
        let normalised = self.select_placed_floor(requested, clamp, &buffers).await?;
        let (raised_to, recorded_time, clamp) = normalised.unwrap_or_else(|| {
            let clamp = clamp.filter(|clamp| Version(clamp.at) < requested);
            (clamp.map_or(requested, |clamp| Version(clamp.at)), None, clamp)
        });
        let in_force = self.home().restorable_version().await?;
        if raised_to > in_force && head.meta.raised_floor().is_none_or(|raised| raised_to > Version(raised.position)) {
            let time = if let Some(time) = recorded_time {
                time
            } else {
                let reads = self.reads();
                let source = SectionSource::new(core.buffers(), Arc::clone(core.memory()));
                let cut = reads.pin_cut(&BTreeSet::from([ShardId::HOME]), raised_to).await?;
                cut.time(&source).await?
            };
            let section = rtdb_value::schema::Framed::encode(&HistoryFloorRaised { position: raised_to, time: time.0 })?
                .into_untyped();
            self.raise_floor_global(rtdb_history::Entry::new(vec![section])?).await?;
        } else {
            // A repeat after an interrupted raise: the record is logged, so it is acknowledged and published again.
            self.acknowledge_globals().await?;
        }
        let head = self.home_head().ok_or_else(no_writer)?;
        if let Some(raised) = head.meta.raised_floor() {
            let version = Version(raised.position);
            let floor = RestorableFloor { position: version.0, time_micros: Some(raised.time.0) };
            let home_rose = core.raise_home_floor(floor).await?;
            let shards_rose = self.raise_shard_floors(version).await?;
            // A held answer lasts while its cut is retained (SHARD-v2 R42): the raise lapses every owner's holds below it with home's.
            let home_database = core.database();
            self.retire_held_answers(home_database, version).await?;
            if home_rose || shards_rose {
                // Home's flush root and each shard's trim root are published the way a database of one shard publishes a
                // raise (`publish_raised_floor`): their next roots record the floors just raised.
                self.flush_all().await?;
            }
        }
        let history = core.retained_history().await?;
        let floor = history.in_force;
        if history.collected_before < floor.position {
            core.flush_read().report_collection().await?;
        }
        Ok(FloorRaise { requested: requested.0, raised_to: raised_to.0, floor, clamp })
    }


    /// R87 X.24, X.37.4: the first writable open of a placed database whose prefix carries no checked marker publishes it,
    /// once the first-open scan passed over every database it covers (`cutover::scan_first_open` at the seat), and while the
    /// open's restoring pause holds every grant, so no owner writes before the marker (point 2). Home appends it at its own
    /// timed grant (point 3, `Home::append_checked_cutover`) and its writer folds it as its own frame. Only Home's stream
    /// carries it: a sealed owner never gets one, and a successor born after it inherits it through the placement snapshot
    /// (point 4). [`Self::finish_checked_open`] then raises the floor and the roots (Z8).
    pub(super) async fn publish_checked_cutover(&mut self) -> Result<()> {
        let marker = self.home.append_checked_cutover().await?;
        let (_, time) = self.home.placement().xact_cutover()
            .ok_or_else(|| invalid("Home folded no checked Xact cutover from the marker it appended"))?;
        let writer = self.writers.get_mut(&ShardId::HOME).ok_or_else(|| invalid("Home's writer runs while shards do"))?;
        let head = writer.head().clone();
        let meta = head.meta.fold_shard_record(
            &rtdb_shard_proof::record::ShardRecord::CutoverChecked { time }, marker.through.0,
        )?;
        writer.rebase(head.with_meta(Arc::new(meta)))?;
        writer.note_frame(marker.through, marker.lsn);
        Ok(())
    }

    /// The folded raise and the floor used by replica admission can land in different head updates.
    pub(super) async fn finish_checked_open(
        &mut self, core: &mut WriterCore, oldest_pin: Option<Version>,
    ) -> Result<()> {
        self.finish_checked_cutover(&core.buffers(), oldest_pin).await?;
        self.acknowledge_globals().await?;
        let raised = self.home_head().and_then(|head| head.meta.raised_floor()).ok_or_else(|| {
            crate::multi::xacts::cutover::in_flight("The checked Xact cutover has not folded its history floor")
        })?;
        let version = Version(raised.position);
        let floor = RestorableFloor { position: raised.position, time_micros: Some(raised.time.0) };
        // The core must learn the physical Home position of the cut from the same committed prefix.
        core.refresh().await?;
        let home_rose = core.flush_read().raise_restorable_floor_to(core.authority()?, floor).await?;
        let owners_rose = self.raise_shard_floors(version).await?;
        self.retire_held_answers(self.database, version).await?;
        let root_needs_floor = core.state().newest_root().is_none_or(|root| root.root_publish.writer_history_floor < raised.position);
        if home_rose || owners_rose || root_needs_floor {
            self.flush_all().await?;
        }
        Ok(())
    }

    /// Finish an interrupted checked open before permitting any owner to receive a client grant.
    async fn finish_checked_cutover(
        &mut self, buffers: &Arc<BufferPool>, oldest_pin: Option<Version>,
    ) -> Result<()> {
        let placement = self.home.placement();
        let Some((marker, time)) = placement.xact_cutover() else { return Ok(()) };
        let home = self.home_head().ok_or_else(|| invalid("Home's writer runs while shards do"))?;
        let floor = home.meta.raised_floor().map(|floor| Version(floor.position));
        let listed = |shard, _| if shard == ShardId::HOME {
            Some(home.catalog().frontier())
        } else {
            self.home.listed_frontier(shard)
        };
        // A durable raise at or above the marker was made after it and is already a fixed point.
        let pending = CutoverFloor::new(marker, marker)?
            .plan_open(OpenMode::Writable, self.database, &placement, floor, listed, oldest_pin)?;
        if pending == FloorOpen::Complete {
            return Ok(());
        }
        if let FloorOpen::PublishRoots(owners) = pending {
            self.publish_cutover_roots(marker, owners).await?;
            if floor.is_some_and(|floor| floor >= marker) {
                return Ok(());
            }
        }
        let owners = placement.independent_streams().map(|(shard, _)| shard).collect();
        let heads: Vec<_> = self.live_fork_heads(&owners, buffers).await?.into_iter().map(|(_, head)| head).collect();
        let minimum = cutover_minimum(&home.meta, &heads, buffers, marker, time).await?;
        let published_home = self.home_head().ok_or_else(|| invalid("Home's writer runs while shards do"))?;
        let listed = |shard, _| if shard == ShardId::HOME {
            Some(published_home.catalog().frontier())
        } else {
            self.home.listed_frontier(shard)
        };
        match CutoverFloor::new(marker, Version(minimum.position))?
            .plan_open(OpenMode::Writable, self.database, &placement, floor, listed, oldest_pin)? {
            FloorOpen::Complete => Ok(()),
            FloorOpen::RaiseFloor(position) => {
                let section = rtdb_value::schema::Framed::encode(&rtdb_fold_persisted::sections::HistoryFloorRaised {
                    position, time: minimum.time.0,
                })?.into_untyped();
                let sections = rtdb_history::Entry::new(vec![section])?;
                self.home.begin_global_sections(sections).await?.commit().await?;
                self.writers.get_mut(&ShardId::HOME).ok_or_else(|| invalid("Home's writer runs while shards do"))?.catch_up().await?;
                self.acknowledge_globals().await?;
                self.publish().await?;
                Ok(())
            }
            FloorOpen::PublishRoots(_) | FloorOpen::ReadAtOrAbove(_) => Err(Anomaly::from_code(crate::errors::SHARD_ROOT_UNCOVERED,
                "The writable cutover could not list every owner at the checked marker")),
        }
    }

    async fn publish_cutover_roots(&mut self, marker: Version, owners: Vec<(ShardId, uuid::Uuid)>) -> Result<()> {
        let mut remote = Vec::new();
        for (shard, _) in owners.into_iter().filter(|(shard, _)| *shard != ShardId::HOME) {
            let through = self.home.cutover_root_beacon(shard, marker).await?;
            if let Some(writer) = self.writers.get_mut(&shard) {
                writer.catch_up().await?;
                let root = self.flush_shard(shard).await?;
                if root.frontier < marker {
                    return Err(Anomaly::from_code(crate::errors::SHARD_ROOT_UNCOVERED,
                        "The owner's root does not cover the Xact cutover marker").with_context("shard", shard.0.into()));
                }
            } else {
                self.home.flush_through(shard, through);
                remote.push((shard, through));
            }
        }
        self.await_published(&remote).await?;
        self.publish().await?;
        Ok(())
    }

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
    async fn a_checked_reader_retires_the_marker_until_it_reaches_the_owner_tie_endpoint() {
        let buffers = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
        let heads = [owner(&[(2, 10), (4, 20), (12, 40)]), owner(&[(7, 20), (15, 50)])];
        let marker = Version(4);
        let minimum = cutover_minimum(&heads[0].meta, &heads, &buffers, marker, Timestamp(20)).await.unwrap();
        let plan = CutoverFloor::new(marker, Version(minimum.position)).unwrap().plan_open(
            OpenMode::ReadOnly, uuid::Uuid::from_u128(1), heads[0].meta.shard_placement(),
            Some(Version(2)), |_, _| Some(Version(2)), None,
        ).unwrap();
        assert_eq!(plan.check_read(marker).unwrap_err().code, rtdb_fold_persisted::errors::CUT_RETIRED);
        assert_eq!(plan.check_read(Version(6)).unwrap_err().code, rtdb_fold_persisted::errors::CUT_RETIRED);
        assert!(plan.check_read(Version(7)).is_ok());
    }

    #[tokio::test]
    async fn floor_selection_can_clamp_without_reading_retired_batch_rows() {
        use rtdb_fold_persisted::sections::HistoryFloorRaised;
        use rtdb_value::schema::Framed;

        let buffers = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
        let head = owner(&[(7, 21), (12, 40)]);
        let section = Framed::encode(&HistoryFloorRaised { position: Version(7), time: 21 }).unwrap().into_untyped();
        let home = head.meta.fold_control_with(&section, 12, &crate::PlacedHead).unwrap();
        let (advance, clamp) = select_raise(&home, &[], &buffers, Version(9), None, Some((Version(8), ShardId(1))))
            .await.unwrap();
        assert_eq!(advance, FloorAdvance::Unchanged(Version(7)));
        assert_eq!(clamp, Some(FloorClamp { holder: FloorHolder::OpenXact, at: 7, shard: Some(1) }));
    }

    #[tokio::test]
    async fn a_checked_open_finishes_an_idle_owner_root_and_the_floor_together() {
        use crate::{ShardPlane, ShardedCore, test_support::{Cell, DATABASE}};
        use rtdb_format::log_record::shard::PlaceRange;

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut core = cell.writer(DATABASE, 1).await;
        ShardPlane::default().start_fixture(&mut core, std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
        let shard = ShardId(1);
        core.split_shard(ShardId::HOME, shard, vec![PlaceRange::of_cells(1, 5)], None).await.unwrap();
        core.shard_flush().await.unwrap();
        let buffers = core.buffers();
        let sharded = core.sharded_or_refuse().unwrap();
        let previous = Timestamp(1_000_001);
        sharded.home.raise_time(previous);
        sharded.home.enter_restoring(Version(u64::MAX));
        // R87 X.37.4: the open's own publication, at Home's timed grant of the marker's version, folded by Home's writer.
        sharded.publish_checked_cutover().await.unwrap();
        let (marker, time) = sharded.home.placement().xact_cutover().unwrap();
        assert!(time >= previous, "the marker's time is a Home grant time, never below the line's last");
        assert_eq!(sharded.home.cut_time(marker), Some(time), "the marker's time is the time Home granted its own version");
        assert_eq!(sharded.home_head().unwrap().meta.shard_placement().xact_cutover(), Some((marker, time)));
        assert_eq!(sharded.home.append_checked_cutover().await.unwrap_err().code,
            rtdb_fold_persisted::errors::TRANSACTION_ORDER, "the marker is published once");

        assert!(sharded.home.listed_frontier(shard).unwrap() < marker);
        sharded.finish_checked_cutover(&buffers, None).await.unwrap();
        assert!(sharded.home.listed_frontier(shard).unwrap() >= marker);
        assert!(sharded.home_head().unwrap().meta.raised_floor().unwrap().position >= marker.0);
        assert!(sharded.home.restoring_cut().is_some());
        let head = sharded.home_head().unwrap().catalog().frontier();
        sharded.finish_checked_cutover(&buffers, None).await.unwrap();
        assert_eq!(sharded.home_head().unwrap().catalog().frontier(), head);
    }

    #[tokio::test]
    async fn checked_open_publishes_a_folded_cutover_floor_to_replica_admission() {
        use crate::{ShardPlane, ShardedCore, test_support::{Cell, DATABASE}};
        use rtdb_format::log_record::shard::PlaceRange;
        use rtdb_shard_proof::record::ShardRecord;

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut core = cell.writer(DATABASE, 1).await;
        ShardPlane::default().start_fixture(&mut core, std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
        let shard = ShardId(1);
        core.split_shard(ShardId::HOME, shard, vec![PlaceRange::of_cells(1, 5)], None).await.unwrap();
        core.shard_flush().await.unwrap();

        let mut sharded = core.take_plane().unwrap().downcast::<Sharded>().ok().unwrap();
        sharded.home.enter_restoring(Version(u64::MAX));
        let marker = sharded.home.append_checked_cutover().await.unwrap();
        let (_, time) = sharded.home.placement().xact_cutover().unwrap();
        let writer = sharded.writers.get_mut(&ShardId::HOME).unwrap();
        let head = writer.head().clone();
        let meta = head.meta.fold_shard_record(&ShardRecord::CutoverChecked { time }, marker.through.0).unwrap();
        writer.rebase(head.with_meta(Arc::new(meta))).unwrap();
        writer.note_frame(marker.through, marker.lsn);

        sharded.finish_checked_cutover(&core.buffers(), None).await.unwrap();
        let folded = sharded.home_head().unwrap().meta.raised_floor().unwrap();
        assert!(sharded.home.restorable_version().await.unwrap() < Version(folded.position));
        sharded.finish_checked_open(&mut core, None).await.unwrap();
        assert_eq!(sharded.home.restorable_version().await.unwrap(), Version(folded.position));
        assert!(sharded.home.restoring_cut().is_some());
    }

    /// R87 X.24, X.37.4: the first writable open of a placed database whose prefix carries no checked marker publishes it at
    /// Home's own timed grant, under the open's pause, then raises the floor and lifts the pause. Placing alone publishes
    /// nothing. Guessed fixture: a second `cell.writer` on the same node reopens the database after the first is dropped.
    #[tokio::test]
    async fn a_first_writable_open_of_a_placed_database_publishes_the_checked_marker() {
        use crate::{ShardPlane, ShardedCore, test_support::{Cell, DATABASE}};
        use rtdb_format::log_record::shard::PlaceRange;

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut core = cell.writer(DATABASE, 1).await;
        ShardPlane::default().start_fixture(&mut core, std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
        core.split_shard(ShardId::HOME, ShardId(1), vec![PlaceRange::of_cells(1, 5)], None).await.unwrap();
        core.shard_flush().await.unwrap();
        assert!(core.sharded_or_refuse().unwrap().home.placement().xact_cutover().is_none(), "placing publishes no marker");
        drop(core);

        let mut core = cell.writer(DATABASE, 1).await;
        ShardPlane::default().start_fixture(&mut core, std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
        let sharded = core.sharded_or_refuse().unwrap();
        let (marker, time) = sharded.home.placement().xact_cutover().expect("the first writable open published the marker");
        assert_eq!(sharded.home.cut_time(marker), Some(time), "the marker's time is Home's grant time of its version");
        assert!(sharded.home_head().unwrap().meta.raised_floor().is_some_and(|floor| floor.position >= marker.0));
        assert!(sharded.home.restoring_cut().is_none(), "the open's pause lifts once the marker and the floor are durable");
    }
}
