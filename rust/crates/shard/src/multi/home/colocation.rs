//! Home closes seated tenancy components using the same ordered drain as other placement moves.

use std::{cmp::Reverse, collections::BTreeMap};
#[cfg(test)]
use std::{sync::Arc, time::Duration};

use rtdb_fold_persisted::history::DbHead;
use rtdb_format::log_record::{Record, shard::{PlaceRange, ShardId, ShardRecord}};
use rtdb_value::{cell::{CellMask, CellRange}, coord::Version, error::{Anomaly, Result}, id::Place};
#[cfg(test)]
use tokio_util::task::AbortOnDropHandle;

use super::{HomeState, drains::tenancy_incarnation};
#[cfg(test)]
use super::{Home, drains::PlacementOrder};

/// Maximum consecutive co-location passes before waiting for a change or retry backoff (R5.3 SP4″).
pub const TENANCY_COLOCATE_ROUNDS: usize = 2;
#[cfg(test)]
const RETRY_BACKOFF: Duration = Duration::from_millis(250);

/// An in-memory move derived from the current register and placement.
#[derive(Debug, PartialEq, Eq)]
pub(in crate::multi) struct ColocationMove {
    hull: CellRange,
    receiver: ShardId,
    epoch: u64,
    places: Vec<PlaceRange>,
    givers: BTreeMap<ShardId, CellMask>,
}

impl ColocationMove {
    pub(super) fn record(&self) -> Record {
        Record::Shard(ShardRecord::Place {
            places: self.places.clone(), shard: self.receiver, epoch: self.epoch, seat: None,
        })
    }
}

#[derive(Default)]
struct Pass {
    moves: Vec<ColocationMove>,
    waiting_for_owner: bool,
}

impl HomeState {
    fn colocation_pass(&self, prefixes: impl IntoIterator<Item = [u8; 4]>) -> Result<Pass> {
        let mut pass = Pass::default();
        let placement = self.meta.shard_placement();
        if !placement.has_placed_owners() {
            return Ok(pass);
        }
        let at = self.sequencer.last();
        let epoch = |shard| {
            if self.registry.holds() || self.unreachable.contains(&shard) {
                return None;
            }
            if shard == ShardId::HOME {
                return Some(self.sequencer.home_epoch().0);
            }
            placement.stream_of(shard)?;
            placement.epoch(shard)
        };
        for prefix in prefixes {
            plan_prefix(&self.meta, prefix, at, epoch, &mut pass)?;
        }
        Ok(pass)
    }

    /// The drain may have waited while a SetTenancy, a Place or a fence changed the plan.
    pub(super) fn require_current_colocation(&self, movement: &ColocationMove) -> Result<()> {
        self.check_not_restoring()?;
        let prefix = ((movement.hull.start >> 32) as u32).to_be_bytes();
        if self.colocation_pass([prefix])?.moves.contains(movement) {
            return Ok(());
        }
        Err(Anomaly::from_code(crate::errors::PLACE_DRAINING, "The tenancy co-location move changed during the drain"))
    }
}

fn plan_prefix(
    meta: &DbHead, prefix: [u8; 4], at: Version, available_epoch: impl Fn(ShardId) -> Option<u64>, pass: &mut Pass,
) -> Result<()> {
    let incarnation = tenancy_incarnation(meta);
    let base = u128::from(u32::from_be_bytes(prefix)) << 32;
    let spans = meta.tenancies_at(prefix, at).flat_map(|(_, tenancy)| tenancy.spans())
        .filter(|span| span.is_seated(incarnation))
        .filter_map(|span| CellRange::wide(base + u128::from(span.range.start()), base + u128::from(span.range.end())))
        .collect();
    let hulls = components(spans);
    if hulls.is_empty() {
        return Ok(());
    }
    let owners = meta.shard_placement().owners_at(Place::At(prefix), at.0)?;
    for hull in hulls {
        let shares: Vec<_> = owners.iter().filter_map(|(cells, owner)| cells.intersect(&hull).map(|part| (part, owner.shard))).collect();
        let mut counts = BTreeMap::<ShardId, u128>::new();
        for (cells, shard) in &shares {
            *counts.entry(*shard).or_default() += cells.end_wide() - u128::from(cells.start);
        }
        if counts.len() <= 1 {
            continue;
        }
        let target = counts.into_iter().filter_map(|(shard, count)| Some((shard, count, available_epoch(shard)?)))
            .min_by_key(|(shard, count, _)| (Reverse(*count), *shard));
        let Some((receiver, _, epoch)) = target else {
            pass.waiting_for_owner = true;
            continue;
        };
        let moved = CellMask::of(shares.into_iter().filter_map(|(cells, shard)| (shard != receiver).then_some(cells)));
        let places = moved.runs().iter().map(|cells| PlaceRange::Cells {
            start: cells.start.to_be_bytes(), end: cells.end.map(u64::to_be_bytes),
        }).collect();
        let givers = meta.shard_placement().partition_cells_at(&moved, at.0)?;
        pass.moves.push(ColocationMove { hull, receiver, epoch, places, givers });
    }
    Ok(())
}

fn components(mut spans: Vec<CellRange>) -> Vec<CellRange> {
    spans.sort_unstable_by_key(|span| span.start);
    let mut hulls: Vec<CellRange> = Vec::new();
    for span in spans {
        if let Some(hull) = hulls.last_mut().filter(|hull| u128::from(span.start) < hull.end_wide()) {
            hull.end = u64::try_from(hull.end_wide().max(span.end_wide())).ok();
        } else {
            hulls.push(span);
        }
    }
    hulls
}

#[cfg(test)]
impl Home {
    /// The caller needs a receiver handoff before a closing Place can be published.
    pub(in crate::multi) fn spawn_tenancy_colocation(self: &Arc<Self>) -> AbortOnDropHandle<()> {
        let home = Arc::clone(self);
        let mut committed = home.globals_committed.subscribe();
        AbortOnDropHandle::new(tokio::spawn(async move {
            loop {
                committed.borrow_and_update();
                let retry = match home.colocate_tenancy().await {
                    Ok(retry) => retry,
                    Err(error) => {
                        tracing::warn!(code = %error.code.name, "Home will retry tenancy co-location");
                        true
                    }
                };
                if retry {
                    // Ignore the notifications from this pass's own arm attempts.
                    committed.borrow_and_update();
                }
                tokio::select! {
                    changed = committed.changed() => if changed.is_err() { break; },
                    () = tokio::time::sleep(RETRY_BACKOFF), if retry => {}
                }
            }
        }))
    }

    async fn colocate_tenancy(self: &Arc<Self>) -> Result<bool> {
        for _ in 0..TENANCY_COLOCATE_ROUNDS {
            let pass = {
                let state = self.lock();
                state.check_not_restoring()?;
                state.colocation_pass(state.meta.tenancy_prefixes())?
            };
            let mut retry = pass.waiting_for_owner;
            for movement in pass.moves {
                let result = match self.begin_placement(PlacementOrder::Colocate(movement)).await {
                    Ok(pending) => pending.commit().await.map(|_| ()),
                    Err(error) => Err(error),
                };
                if let Err(error) = result {
                    retry = true;
                    tracing::debug!(code = %error.code.name, "A tenancy co-location move will be derived again");
                }
            }
            if !retry {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_fold_persisted::{catalog::roots::host_inventory, history::{Restore, TenancyEdits}};
    use rtdb_history::frame_header::FrameCoordinates;
    use rtdb_typed::tenancy::{FamilyId, FamilyKey, SeatEdit, TenancySeat};
    use rtdb_value::{cell::{Cell, KeyHashRange}, coord::{Cut, Lsn, TimedCut, WriterEpoch}, timestamp::Timestamp};

    const PREFIX: [u8; 4] = [0; 4];

    fn cells(start: u64, end: u64) -> PlaceRange {
        PlaceRange::Cells { start: start.to_be_bytes(), end: Some(end.to_be_bytes()) }
    }

    fn seated(spans: &[(u32, u64)], places: Vec<PlaceRange>) -> Result<DbHead> {
        let database = [1; 16];
        let inventory = host_inventory();
        let genesis = DbHead::genesis(database);
        let admission = genesis.admitted_schemas().lazy_admissions(&inventory)?.unwrap();
        let meta = genesis.admit_schemas(admission, &inventory)?.fold_shard_record(&ShardRecord::Place {
            places, shard: ShardId(1), epoch: 1, seat: None,
        }, 1)?.advance(TimedCut { basis: Cut::new(database, 2), system_time: Timestamp(10) })?;
        let edits = spans.iter().copied().enumerate().map(|(i, (start, end))| {
            let key = FamilyKey { prefix: PREFIX, family: FamilyId([i as u8; 32]) };
            let seat = TenancySeat { range: KeyHashRange::new(start, end).unwrap(), participant: [2; 32], claims_required: true };
            (key, SeatEdit { seats: vec![seat], vacate: vec![], replaced: vec![], decision: [3; 32] })
        }).collect();
        let edits = TenancyEdits::new(meta.fence_incarnation(), edits).unwrap();
        meta.with_home_tenancy_edits(&edits)
    }

    #[tokio::test]
    async fn tenancy_colocation_closes_the_component_and_leaves_an_abutting_family_alone() -> Result<()> {
        let meta = seated(&[(10, 30), (25, 60), (60, 80)], vec![cells(27, 40), cells(50, 80)])?;
        let log = Arc::new(crate::MemoryHomeLog::starting_at(logkeeper_contract::Lsn(1)));
        let home = Home::new(log, FrameCoordinates::default(), WriterEpoch(7), Version(2), meta);
        let plan = home.lock().colocation_pass([PREFIX])?.moves.pop().unwrap();
        assert_eq!(plan.hull, CellRange::new(10, Some(60))?);
        assert_eq!(plan.receiver, ShardId::HOME);
        assert_eq!(plan.places, [cells(27, 40), cells(50, 60)]);
        assert!(!home.colocate_tenancy().await?);
        let placement = home.placement();
        assert!(placement.version() > 2);
        for cell in 10..60 {
            assert_eq!(placement.owner(Cell::At(cell)).shard, ShardId::HOME);
        }
        assert_eq!(placement.owner(Cell::At(60)).shard, ShardId(1));
        assert!(home.lock().colocation_pass([PREFIX])?.moves.is_empty());
        Ok(())
    }

    #[test]
    fn tenancy_colocation_rechecks_the_givers_of_an_unchanged_cell_mask() -> Result<()> {
        let place = |start, end, shard| ShardRecord::Place {
            places: vec![cells(start, end)], shard: ShardId(shard), epoch: 1, seat: None,
        };
        let meta = seated(&[(10, 70)], vec![cells(25, 45)])?
            .fold_shard_record(&place(45, 50, 2), 3)?;
        let planned = |meta: &DbHead, at| {
            let mut pass = Pass::default();
            plan_prefix(meta, PREFIX, Version(at), |_| Some(1), &mut pass)?;
            Ok::<_, Anomaly>(pass.moves.pop().unwrap())
        };
        let initial = planned(&meta, 3)?;
        assert_eq!(initial.receiver, ShardId::HOME);
        assert_eq!(initial.places, [cells(25, 50)]);
        assert_eq!(initial.givers, BTreeMap::from([
            (ShardId(1), CellMask::of([CellRange::new(25, Some(45))?])),
            (ShardId(2), CellMask::of([CellRange::new(45, Some(50))?])),
        ]));

        let changed = meta.fold_shard_record(&place(40, 50, 2), 4)?;
        let replanned = planned(&changed, 4)?;
        assert_eq!((initial.receiver, &initial.places), (replanned.receiver, &replanned.places));
        assert_ne!(initial, replanned);
        Ok(())
    }

    #[test]
    fn tenancy_colocation_breaks_ties_by_shard_retargets_and_skips_unseated_spans() -> Result<()> {
        let meta = seated(&[(10, 30)], vec![cells(20, 30)])?;
        let planned = |meta: &DbHead, at, blocked| {
            let mut pass = Pass::default();
            plan_prefix(meta, PREFIX, Version(at), |shard| (Some(shard) != blocked).then_some(1), &mut pass)?;
            Ok::<_, Anomaly>(pass.moves)
        };
        assert_eq!(planned(&meta, 2, None)?[0].receiver, ShardId::HOME);
        assert_eq!(planned(&meta, 2, Some(ShardId::HOME))?[0].receiver, ShardId(1));
        let restore = Restore { position: 2, cap: Timestamp(10), at: 3, through: 2, root: [4; 32],
            kept: None, scope_change: None, previous_marker: None };
        let inherited = meta.restored(restore)?;
        assert!(planned(&inherited, 3, None)?.is_empty());
        Ok(())
    }
}
