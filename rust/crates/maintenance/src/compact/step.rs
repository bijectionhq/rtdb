use std::sync::Arc;

use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_format::event::{EncodedEvent, PageEvent};
use rtdb_fold_core::temporal::{AdmittedPolygonCalculator, PolygonView};
use rtdb_storage_encoding::id::Iid;
use rtdb_value::{time::Interval, error::Result, timestamp::Timestamp};

use super::{fate_step::CellsSeen, row_fate::{Found, merged}, same_time_step::{PartsSeen, part_stays}};

#[path = "resolution_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod resolution_step;
use resolution_step as resolution;

#[path = "cohort_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cohort_step;
use cohort_step as step;

#[path = "visit_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod visit_step;
use visit_step as visit;

#[path = "merge_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod merge_step;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod row_step;
use row_step::Turn;

pub(crate) struct MergeStep {
    states: EntityState<AdmittedPolygonCalculator>,
    last_prunable_time: Option<i64>,
}

impl MergeStep {
    pub(crate) fn new(horizon: Option<Timestamp>) -> Self {
        let last_prunable_time = super::horizon_step::last_prunable(horizon.map(|floor| floor.0));
        Self { states: EntityState::new(), last_prunable_time }
    }

    /// What the entity's newer events and the horizon leave of `event`.
    pub(crate) fn visit(
        &mut self,
        event: &PageEvent,
        same_time_erase: impl FnOnce() -> bool,
        memory: &Arc<MemoryBudget>,
    ) -> Result<Found> {
        let calculator = self.states.get(event.iid, || {
            AdmittedPolygonCalculator::new(None, Arc::clone(memory))
        });
        let Some(seen) = calculator.visit(&event.header(), |polygon| {
            polygon.each_range(CellsSeen::none(self.last_prunable_time), |seen, (lower, upper, system_to)| {
                Ok(seen.with(lower.0, upper.0, system_to.0))
            })
        })?
        else {
            return Ok(merged(row_step::covered(event.op)));
        };
        let marker = row_step::cohort_marker(event.op, row_step::asks_cohort(event.op).then(same_time_erase));
        // A same-time cohort needs one output while file precedence resolves its operation order.
        let until = seen.current_until(marker, visit::tied_time(event.position.is_some(), event.system_from.0));
        Ok(merged(row_step::uncovered(event.op, until)))
    }
}

/// Page and trie order group consecutive events of the same IID.
struct EntityState<State> {
    current: Option<(Iid, State)>,
}

impl<State> EntityState<State> {
    fn new() -> Self {
        Self { current: None }
    }

    fn get(&mut self, iid: Iid, init: impl FnOnce() -> State) -> &mut State {
        if step::changed_entity(self.current.as_ref().map(|(current, _)| *current == iid)) { self.current = None; }
        &mut self.current.get_or_insert_with(|| (iid, init())).1
    }
}

struct SameTimeState {
    calculator: AdmittedPolygonCalculator,
    cohort: resolution::Cohort,
}

pub(crate) fn needs_same_time_resolution(events: &[PageEvent]) -> bool {
    let ordered = events.is_sorted_by(|left, right| left.iid < right.iid);
    if let Some(scan) = merge_step::scan_without_visiting(ordered, events.len()) { return scan; }
    events.iter().any(|event| merge_step::needs_resolution(event.op, event.valid_time.is_empty(), event.system_from.0))
}

/// `stays` counts each event by what the newer ones of its time leave of it: no row, itself or several parts. An erase that
/// stays leaves one row and is not asked about.
pub(crate) fn resolve_same_time(
    events: &[PageEvent],
    memory: &Arc<MemoryBudget>,
    stays: &mut impl FnMut(Found) -> bool,
) -> Result<(Vec<PageEvent>, Vec<Arc<MemoryReservation>>)> {
    let mut result = Vec::new();
    let mut charges = Vec::new();
    let mut states = EntityState::new();
    for event in events {
        let state = states.get(event.iid, || SameTimeState {
            calculator: AdmittedPolygonCalculator::new(None, Arc::clone(memory)),
            cohort: resolution::fresh(),
        });
        take_turn(state, event, memory, stays, &mut result, &mut charges)?;
    }
    Ok((result, charges))
}

/// Gives `event` its turn in the cohort of its time, as [`row_step::plan`] says.
fn take_turn(
    state: &mut SameTimeState,
    event: &PageEvent,
    memory: &Arc<MemoryBudget>,
    stays: &mut impl FnMut(Found) -> bool,
    result: &mut Vec<PageEvent>,
    charges: &mut Vec<Arc<MemoryReservation>>,
) -> Result<()> {
    let plan = row_step::plan(state.cohort, event.op, event.system_from.0);
    if plan.reset { state.calculator.reset(); }
    state.cohort = plan.next;
    match plan.turn {
        Turn::Hidden { behind, whole, parts } => {
            stays(Found::SameTime { behind, whole, parts });
        }
        Turn::Mark => mark_erase(&mut state.calculator, event, memory, result, charges)?,
        Turn::Resolve => {
            stays(resolve_row(&mut state.calculator, event, memory, result, charges)?);
        }
    }
    Ok(())
}

/// An erase covers its whole entity, so its marker does too.
fn mark_erase(
    calculator: &mut AdmittedPolygonCalculator,
    event: &PageEvent,
    memory: &Arc<MemoryBudget>,
    result: &mut Vec<PageEvent>,
    charges: &mut Vec<Arc<MemoryReservation>>,
) -> Result<()> {
    calculator.visit(&event.header(), |_| Ok(()))?;
    charges.push(reserve_row(event, memory)?);
    let mut marker = event.clone();
    marker.valid_time = Interval::ALL;
    result.push(marker);
    Ok(())
}

/// What encoding an event may hold at once: its document's decoded cells, and the event itself.
pub(crate) fn row_bytes(event: &PageEvent) -> Result<usize> {
    crate::merge_step::row_size(
        event.document_bytes()?,
        0,
        event.delete_units().map_or(0, <[u8]>::len),
        std::mem::size_of::<PageEvent>() + 128,
    )
    .ok_or_else(|| crate::invalid("Compaction row size overflow"))
}

fn reserve_row(event: &PageEvent, memory: &Arc<MemoryBudget>) -> Result<Arc<MemoryReservation>> {
    let bytes = step::copy_bytes(row_bytes(event)?)
        .ok_or_else(|| crate::invalid("Resolved row allocation overflow"))?;
    memory.reserve(bytes)
}

/// A part of a row, with what its copy is charged.
type Part = (PageEvent, Arc<MemoryReservation>);

/// The parts of `event` that the newer rows of its time leave in `polygon`.
fn staying_parts(polygon: PolygonView<'_>, event: &PageEvent, memory: &Arc<MemoryBudget>) -> Result<(PartsSeen, Vec<Part>)> {
    let none = (PartsSeen::none(event.system_from.0), Vec::new());
    polygon.each_range(none, |(seen, mut stay), (valid_from, valid_to, system_to)| {
        if part_stays(event.system_from.0, system_to.0) {
            let charge = reserve_row(event, memory)?;
            let mut part = event.clone();
            part.valid_time = Interval::new(valid_from, valid_to)?;
            stay.push((part, charge));
        }
        Ok((seen.with(system_to.0), stay))
    })
}

fn resolve_row(
    calculator: &mut AdmittedPolygonCalculator,
    event: &PageEvent,
    memory: &Arc<MemoryBudget>,
    result: &mut Vec<PageEvent>,
    charges: &mut Vec<Arc<MemoryReservation>>,
) -> Result<Found> {
    let header = event.header();
    let whole = row_step::whole_row(header.position.is_some(), header.commit_position, header.op);
    let mut parts = PartsSeen::none(event.system_from.0);
    calculator.visit(&header, |polygon| {
        if whole {
            charges.push(reserve_row(event, memory)?);
            result.push(event.clone());
            return Ok(());
        }
        let (seen, stay) = staying_parts(polygon, event, memory)?;
        parts = seen;
        for (part, charge) in stay {
            charges.push(charge);
            result.push(part);
        }
        Ok(())
    })?;
    let (behind, whole, parts) = merge_step::resolved(whole, parts.staying());
    Ok(Found::SameTime { behind, whole, parts })
}
