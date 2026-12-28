//! The retained fold's fact reads for History's basis decision.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod open_basis_step;

use std::sync::Arc;

use rtdb_history::basis::{BasisSelector, History, OpenedBasis, RestoreLink};
use rtdb_unit_store::cache::BufferPool;
use rtdb_storage_encoding::coord::{Cut, TimedCut, Version};
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};

use crate::HeadState;
use super::{BasisHead, basis_head::{TrailingTime, trailing_time}};

#[derive(Clone, Copy)]
pub enum BasisRequest {
    Head,
    Exact(Version),
    AsOf(Timestamp),
}

pub async fn open_basis<C>(
    head: &HeadState, buffers: &Arc<BufferPool>, observed: BasisHead,
    request: BasisRequest, version_floor: Version, time_floor: Timestamp,
    inherited: Option<(Version, Option<Timestamp>)>,
    coverage: C,
) -> Result<OpenedBasis<C>> {
    let version = observed.version();
    let times = BasisTimes::new(head, buffers, observed, inherited);
    let read = |version| times.recorded_data_time(version);
    let history = History::new(
        Cut { version, ..head.cut().basis },
        version_floor.max(head.meta.floor_version()),
        Some(time_floor.max(head.catalog().fold().read_floor())),
    );
    let selector = match request {
        BasisRequest::Head => BasisSelector::Head,
        BasisRequest::Exact(target) => {
            if let Some(undone) = times.undone_before_birth(target).await? { return Err(undone); }
            BasisSelector::Exact(target)
        }
        BasisRequest::AsOf(asked) => return history.open_as_of(asked, read(version).await?, &times.restores, read, coverage).await,
    };
    history.open_basis_async(selector, &times.restores, |cut| read(cut.version()), coverage).await
}

/// The surviving cut held by a timestamp on this observed head, including the cap of an undone interval.
pub async fn retention_version_at(head: &HeadState, buffers: &Arc<BufferPool>, time: Timestamp) -> Result<Version> {
    let observed = head.basis_head();
    let version = observed.version();
    let times = BasisTimes::new(head, buffers, observed, None);
    let read = |version| times.recorded_data_time(version);
    History::retention_version_at(version, time, read(version).await?, &times.restores, read).await
}

/// The first surviving version that reaches `time` on the same prefix observed by AsOf.
pub async fn first_surviving_version_at_or_after(
    head: &HeadState, buffers: &Arc<BufferPool>, time: Timestamp,
) -> Result<Option<Version>> {
    let observed = head.basis_head();
    let times = BasisTimes::new(head, buffers, observed, None);
    History::first_surviving_version_at_or_after(observed.version(), time, &times.restores, |version| {
        times.recorded_data_time(version)
    }, head.live().crossing_hint()).await.inspect(|first| {
        if let Some(at) = first { head.live().remember_crossing(*at); }
    })
}

/// The position of the batch that wrote a surviving event that recorded only its system time.
/// Such events have unique times. Events written at a tie record their position.
pub async fn batch_written_at(head: &HeadState, storage: &Arc<BufferPool>, time: Timestamp) -> Result<Version> {
    let first = first_surviving_version_at_or_after(head, storage, time).await?;
    Ok(Version(super::batch_times::asked::written_at(first.map(|at| at.0), head.cut().basis.version().0)))
}

struct BasisTimes<'a> {
    head: &'a HeadState,
    buffers: &'a Arc<BufferPool>,
    observed: BasisHead,
    inherited: Option<(Version, Option<Timestamp>)>,
    restores: Vec<RestoreLink>,
}

impl<'a> BasisTimes<'a> {
    fn new(
        head: &'a HeadState, buffers: &'a Arc<BufferPool>, observed: BasisHead,
        inherited: Option<(Version, Option<Timestamp>)>,
    ) -> Self {
        let restores = head.meta.lineage().restore_links().filter(|link| link.marker <= observed.version()).collect();
        Self { head, buffers, observed, inherited, restores }
    }

    /// The refusal of a version that a restore of the history this database was born from undid. It names the cap with the time
    /// that a read at the cap answers. History judges the restores of this database itself.
    async fn undone_before_birth(&self, version: Version) -> Result<Option<Anomaly>> {
        let local = self.restores.iter().any(|link| {
            open_basis_step::locally_undone(link.cap.0, link.marker.0, version.0)
        });
        let span = open_basis_step::ancestor_request(local, version.0)
            .and_then(|at| self.head.meta.lineage().undone_before_birth(at))
            .map(|span| (span.cap, span.marker));
        let Some(read) = open_basis_step::cap_read(span) else { return Ok(None); };
        let time = self.recorded_data_time(Version(read.cap)).await?;
        let (marker, cap, cap_time) = open_basis_step::refusal(read, time.map(|time| time.0));
        Ok(Some(Anomaly::cut_undone(self.head.cut().basis.database_id(), marker, cap, cap_time)))
    }

    async fn recorded_data_time(&self, version: Version) -> Result<Option<Timestamp>> {
        if let Some(time) = self.observed.lookup(version, self.inherited) {
            return Ok(time);
        }
        let index = self.restores.partition_point(|link| link.marker > version);
        data_time(self.head, self.buffers, self.restores.get(index).copied(), version).await
    }
}

/// The system time of `version` in the history of `head`: that of the newest batch at or below it that the history still
/// holds. `None` where no batch assigned one. Every answer about the time of a version comes from here, for a restored
/// database and for a fork too, so one version never has two times. Only a decision asks the index by itself, through the
/// keys it reads (`ReadKey::BatchTime`).
pub async fn surviving_data_time(
    head: &HeadState, buffers: &Arc<BufferPool>, version: Version,
) -> Result<Option<Timestamp>> {
    let restore = head.meta.lineage().restore_links().find(|link| link.marker <= version);
    data_time(head, buffers, restore, version).await
}

/// [`surviving_data_time`] of a version that must have one.
pub async fn batch_time(head: &HeadState, buffers: &Arc<BufferPool>, version: Version) -> Result<Timestamp> {
    match open_basis_step::batch_result(surviving_data_time(head, buffers, version).await) {
        Ok(time) => Ok(time),
        Err(Some(error)) => Err(error),
        Err(None) => Err(Anomaly::from_code(
            crate::errors::BASIS_UNRETAINED, "The requested cut is no longer retained",
        )),
    }
}

/// The time of a version at or above the newest batch `current`, after its newest applicable restore. `None` where only
/// the batch index knows it. `below_root` is [`crate::history::DbHead::starts_below_root`] of that batch.
pub fn trailing_data_time(current: TimedCut, restore: Option<RestoreLink>, below_root: bool) -> Option<Option<Timestamp>> {
    let committed_before = restore.and_then(|link| link.marker_commit).is_some_and(|commit| current.system_time < commit);
    match trailing_time(current.basis.version(), restore.map(|link| link.marker), committed_before, below_root) {
        TrailingTime::Restore => Some(restore.and_then(|link| link.cap_time)),
        TrailingTime::Head => Some((current.system_time != Timestamp::MIN).then_some(current.system_time)),
        TrailingTime::Index => None,
    }
}

async fn data_time(
    head: &HeadState, buffers: &Arc<BufferPool>, restore: Option<RestoreLink>, version: Version,
) -> Result<Option<Timestamp>> {
    let current = head.cut();
    if version >= current.basis.version()
        && let Some(time) = trailing_data_time(current, restore, head.meta.starts_below_root(current.basis.version()))
    {
        return Ok(time);
    }
    Ok(super::batch_times::indexed_batch(head, buffers, version).await?.map(|(_, time)| time))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{catalog::PageCache, history::{DbHead, Restore}, live::TransactionBuffer};
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_storage_encoding::{coord::SpaceId, position::{TransactionKey, TxId}};
    use rtdb_value::error::{CUT_RETIRED, CUT_UNDONE, HISTORY_WINDOW};

    #[tokio::test]
    async fn indexed_floor_keeps_batch_gaps_and_ties_across_absorption() -> Result<()> {
        let database = [9; 16];
        let memory = MemoryBudget::new(1 << 20);
        let keys = rtdb_keys::memory::lineage_keys();
        let pool = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
        let state = crate::PartitionState::empty(Default::default(), keys.clone())?;
        for (version, time) in [(7, 90), (13, 100), (19, 100), (29, 300)] {
            let tx = TransactionKey { tx_id: TxId(version), system_time: Timestamp(time) };
            let buffer = TransactionBuffer::new(state.snapshot(), tx, Arc::clone(&memory))?;
            state.apply(&buffer.stage()?)?;
        }
        let meta = DbHead::genesis(database).advance(TimedCut { basis: Cut::new(database, 29), system_time: Timestamp(300) })?;
        let live = HeadState::empty(SpaceId([9; 32]), meta, &rtdb_unit_store::memory::writer(), PageCache::new(memory),
            Default::default(), keys).with_snapshot(state.snapshot());
        let frozen = state.freeze()?;
        state.absorb(frozen.hi())?;
        let absorbed = live.clone().with_snapshot(state.snapshot());
        for head in [&live, &absorbed] {
            for (ask, first, held) in [(100, 13, 28), (100, 13, 28), (101, 29, 28), (90, 7, 12), (99, 13, 12)] {
                assert_eq!(first_surviving_version_at_or_after(head, &pool, Timestamp(ask)).await?, Some(Version(first)));
                assert_eq!(retention_version_at(head, &pool, Timestamp(ask)).await?, Version(held));
            }
            let inherited = open_basis(
                head, &pool, head.basis_head(), BasisRequest::Exact(Version(12)), Version(0), Timestamp::MIN,
                Some((Version(12), Some(Timestamp(95)))), (),
            ).await?;
            assert_eq!(inherited.recorded_time(), Some(Timestamp(95)));
            assert_eq!(surviving_data_time(head, &pool, Version(12)).await?, Some(Timestamp(90)));
            assert_eq!(surviving_data_time(head, &pool, Version(6)).await?, None);
        }
        Ok(())
    }

    #[tokio::test]
    async fn hosted_basis_uses_marker_commit_and_independent_retention_coordinates() -> Result<()> {
        let database = [9; 16];
        let memory = MemoryBudget::new(1 << 20);
        let keys = rtdb_keys::memory::lineage_keys();
        let pool = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
        let state = crate::PartitionState::empty(Default::default(), keys.clone())?;
        for (version, time) in [(5, 90), (10, 100), (15, 150), (19, 190), (21, 300)] {
            let tx = TransactionKey { tx_id: TxId(version), system_time: Timestamp(time) };
            let buffer = TransactionBuffer::new(state.snapshot(), tx, Arc::clone(&memory))?;
            state.apply(&buffer.stage()?)?;
        }
        let cut = |version, time| TimedCut { basis: Cut::new(database, version), system_time: Timestamp(time) };
        let meta = DbHead::genesis(database).advance(cut(19, 190))?.restored(Restore {
            position: 10, cap: Timestamp(100), marker_commit: Some(Timestamp(200)), at: 20,
            through: 19, root: [0; 32], scope_change: None, previous_marker: None,
        })?.advance(cut(21, 300))?;
        let head = HeadState::empty(SpaceId([9; 32]), meta, &rtdb_unit_store::memory::writer(), PageCache::new(memory),
            Default::default(), keys).with_snapshot(state.snapshot()).with_applied_version(Version(23));
        let select = |request, version, time| open_basis(
            &head, &pool, head.basis_head(), request, Version(version), Timestamp(time), None, (),
        );

        assert_eq!(select(BasisRequest::AsOf(Timestamp(95)), 0, 90).await?.cut(), Cut::new(database, 9));
        let cap = select(BasisRequest::AsOf(Timestamp(100)), 10, 100).await?;
        assert_eq!((cap.cut().position(), cap.recorded_time(), cap.effective_cap()), (10, Some(Timestamp(100)), Some(Timestamp(100))));
        for ask in [101, 150, 199] {
            let error = select(BasisRequest::AsOf(Timestamp(ask)), 21, 300).await.unwrap_err();
            assert_eq!(error.code.name, CUT_UNDONE);
            assert_eq!(error.context["cap-position"], 10);
            assert_eq!(error.context["restored-marker"], 20);
        }
        let marker = select(BasisRequest::AsOf(Timestamp(200)), 0, 0).await?;
        assert_eq!((marker.cut().position(), marker.recorded_time()), (20, Some(Timestamp(100))));
        for (asked, held) in [(95, 9), (100, 10), (101, 10), (150, 10), (199, 10), (200, 20), (250, 20), (300, 23)] {
            assert_eq!(retention_version_at(&head, &pool, Timestamp(asked)).await?, Version(held));
        }
        for (asked, first) in [
            (90, Some(5)), (95, Some(10)), (100, Some(10)), (101, Some(20)), (150, Some(20)),
            (191, Some(20)), (200, Some(20)), (201, Some(21)), (300, Some(21)), (301, None),
        ] {
            assert_eq!(first_surviving_version_at_or_after(&head, &pool, Timestamp(asked)).await?, first.map(Version));
        }
        assert_eq!(select(BasisRequest::AsOf(Timestamp(250)), 0, 200).await.unwrap_err().code.name, HISTORY_WINDOW);
        assert_eq!(select(BasisRequest::AsOf(Timestamp(100)), 11, 0).await.unwrap_err().code.name, CUT_RETIRED);
        assert_eq!(select(BasisRequest::AsOf(Timestamp(300)), 0, 0).await?.cut().position(), 23);
        for at in [10, 20, 21] {
            assert_eq!(select(BasisRequest::Exact(Version(at)), 0, 0).await?.cut().position(), at);
        }
        for at in [11, 19] {
            assert_eq!(select(BasisRequest::Exact(Version(at)), 0, 0).await.unwrap_err().code.name, CUT_UNDONE);
        }
        assert_eq!(select(BasisRequest::Head, 0, 0).await?.cut().position(), 23);
        // Batches 15 and 19 are still in the index. The marker holds the time of the batch it went back to.
        for (at, time) in [(9, 90), (10, 100), (20, 100), (21, 300), (23, 300)] {
            assert_eq!(surviving_data_time(&head, &pool, Version(at)).await?, Some(Timestamp(time)), "{at}");
            assert_eq!(batch_time(&head, &pool, Version(at)).await?, Timestamp(time), "{at}");
            let keys = std::collections::BTreeSet::from([crate::persisted::ReadKey::BatchTime { pos: at }]);
            let mut admission = crate::persisted::read_admission(1 << 20)?;
            let reads = crate::persisted::prefetch(&head, &pool, &keys, head.cut(), &mut admission).await?;
            assert_eq!(reads.batch_time(at)?, Some(Timestamp(time)), "a decision reads the same time at {at}");
        }
        for time in [None, Some(Timestamp(400))] {
            let version = Version(23);
            let recorded = BasisHead::Recorded { version, time };
            for request in [BasisRequest::Head, BasisRequest::AsOf(Timestamp(400))] {
                let opened = open_basis(
                    &head, &pool, recorded, request, Version(0), Timestamp::MIN,
                    Some((version, Some(Timestamp(300)))), (),
                ).await?;
                assert_eq!((opened.cut().version(), opened.recorded_time()), (version, time));
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn a_child_refuses_a_version_that_a_restore_of_its_parent_undid() -> Result<()> {
        use rtdb_catalog::publish::ForkEdge;
        use rtdb_storage_encoding::coord::Lsn;

        let (parent, child) = ([9; 16], [8; 16]);
        let memory = MemoryBudget::new(1 << 20);
        let keys = rtdb_keys::memory::lineage_keys();
        let pool = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
        let state = crate::PartitionState::empty(Default::default(), keys.clone())?;
        for (version, time) in [(5, 90), (10, 100), (15, 150), (19, 190), (21, 300)] {
            let tx = TransactionKey { tx_id: TxId(version), system_time: Timestamp(time) };
            let buffer = TransactionBuffer::new(state.snapshot(), tx, Arc::clone(&memory))?;
            state.apply(&buffer.stage()?)?;
        }
        let cut = |version, time| TimedCut { basis: Cut::new(parent, version), system_time: Timestamp(time) };
        let restored = DbHead::genesis(parent).advance(cut(19, 190))?.restored(Restore {
            position: 10, cap: Timestamp(100), marker_commit: Some(Timestamp(200)), at: 20,
            through: 19, root: [0; 32], scope_change: None, previous_marker: None,
        })?.advance(cut(21, 300))?;
        let edge = ForkEdge { predecessor: SpaceId([1; 32]), through: Lsn(21), frontier: Version(21), evidence: [7; 32] };
        let born = |at| -> Result<HeadState> {
            let meta = DbHead::fork_child(&restored, parent, child, 21, at, edge, Default::default())?;
            Ok(HeadState::empty(SpaceId([8; 32]), meta, &rtdb_unit_store::memory::writer(), PageCache::new(Arc::clone(&memory)),
                Default::default(), keys.clone()).with_snapshot(state.snapshot()))
        };
        let head = born(None)?;
        for at in [11, 15, 19] {
            // The floor lies above the version, and the restore is named all the same.
            for floor in [0, 21] {
                let undone = open_basis(&head, &pool, head.basis_head(), BasisRequest::Exact(Version(at)), Version(floor),
                    Timestamp::MIN, None, ()).await.unwrap_err();
                assert_eq!(undone, Anomaly::cut_undone(child, 20, 10, Some(100)), "{at}");
            }
            assert_eq!(head.meta.check_not_undone(at).unwrap_err().code.name, CUT_UNDONE);
            assert_eq!(head.meta.undone_cap(at), Some(10));
        }
        for at in [10, 20, 21] {
            let opened = open_basis(&head, &pool, head.basis_head(), BasisRequest::Exact(Version(at)), Version(0),
                Timestamp::MIN, None, ()).await?;
            assert_eq!(opened.cut(), Cut::new(child, at));
            assert!(head.meta.check_not_undone(at).is_ok());
        }
        let at_cap = born(Some(cut(10, 100)))?;
        assert_eq!(at_cap.meta.fork_line_start(Lsn(1))?, Version(22));
        assert_eq!(at_cap.meta.undone_cap(15), Some(10));
        assert!(at_cap.meta.undone_floor(15).is_some());
        let below = born(Some(cut(9, 90)))?;
        assert_eq!(below.meta.fork_line_start(Lsn(1))?, Version(22));
        assert!(below.meta.check_not_undone(15).is_ok(), "the child holds neither the version nor the cap");
        assert!(below.meta.undone_floor(15).is_some());
        Ok(())
    }
}
