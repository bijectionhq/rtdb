use std::sync::Arc;

use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_format::event::{EncodedEvent, PageEvent};
use rtdb_fold_core::temporal::AdmittedPolygonCalculator;
use rtdb_value::{time::{EventOp, Interval}, id::Iid, error::Result, timestamp::Timestamp};

use super::{fate_step::CellsSeen, row_fate::Found, same_time_step::{PartsSeen, part_stays, stays_whole}};
use crate::merge::row_bytes;

#[path = "resolution_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod resolution_step;
use resolution_step as resolution;

#[path = "cohort_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cohort_step;
use cohort_step::{self as step, Action};

#[path = "visit_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod visit_step;
use visit_step as visit;

pub(crate) struct MergeStep {
    states: EntityState<AdmittedPolygonCalculator>,
    last_prunable_time: Option<i64>,
}

impl MergeStep {
    pub(crate) fn new(horizon: Option<Timestamp>) -> Self {
        // The horizon is the first readable time, including every retained version that ties there.
        let last_prunable_time = horizon.and_then(|floor| floor.0.checked_sub(1));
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
        let erase = event.op == EventOp::Erase;
        let Some(seen) = calculator.visit(&event.header(), |polygon| {
            polygon.each_range(CellsSeen::none(self.last_prunable_time), |seen, (lower, upper, system_to)| {
                Ok(seen.with(lower.0, upper.0, system_to.0))
            })
        })?
        else {
            return Ok(merged(erase, None));
        };
        let marker = visit::marker(erase, visit::asks_cohort(erase).then(same_time_erase));
        // A same-time cohort needs one output while file precedence resolves its operation order.
        let until = seen.current_until(marker, visit::tied_time(event.position.is_some(), event.system_from.0));
        Ok(merged(erase, Some(until)))
    }
}

/// `answer` is `None` for an event that an erase met before covers.
fn merged(erase: bool, answer: Option<Option<i64>>) -> Found {
    let (behind, erase, until) = visit::merged(erase, answer);
    Found::Merged { behind, erase, until }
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
    let exceptional = resolution::inspect_exceptions(ordered, events.len()) && events.iter().any(|event| step::exceptional(
        event.op == EventOp::Erase, event.valid_time.is_empty(), visit::at_last_time(event.system_from.0),
    ));
    step::needs_scan(ordered, exceptional)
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
        let erase = event.op == EventOp::Erase;
        let action = step::action(state.cohort.erased, erase);
        let at = event.system_from.0;
        let changed = step::reset_time(state.cohort.time, at);
        let (next, reset) = resolution::advance(state.cohort, at, changed, erase);
        if reset { state.calculator.reset(); }
        state.cohort = next;
        match action {
            Action::Behind => {
                let (behind, whole, parts) = resolution::same_time(true, false, 0);
                stays(Found::SameTime { behind, whole, parts });
            }
            Action::Erase => {
                state.calculator.visit(&event.header(), |_| Ok(()))?;
                charges.push(reserve_row(event, memory)?);
                let mut marker = event.clone();
                marker.valid_time = Interval::ALL;
                result.push(marker);
            }
            Action::Resolve => {
                stays(resolve_row(&mut state.calculator, event, memory, &mut result, &mut charges)?);
            }
        }
    }
    Ok((result, charges))
}

fn reserve_row(event: &PageEvent, memory: &Arc<MemoryBudget>) -> Result<Arc<MemoryReservation>> {
    let bytes = step::copy_bytes(row_bytes(event)?)
        .ok_or_else(|| crate::invalid("Resolved row allocation overflow"))?;
    memory.reserve(bytes)
}

fn resolve_row(
    calculator: &mut AdmittedPolygonCalculator,
    event: &PageEvent,
    memory: &Arc<MemoryBudget>,
    result: &mut Vec<PageEvent>,
    charges: &mut Vec<Arc<MemoryReservation>>,
) -> Result<Found> {
    let header = event.header();
    let whole = stays_whole(header.position.is_some(), header.commit_position, header.op == EventOp::Redacted);
    let mut parts = PartsSeen::none(event.system_from.0);
    calculator.visit(&header, |polygon| {
        if whole {
            charges.push(reserve_row(event, memory)?);
            result.push(event.clone());
            return Ok(());
        }
        let (seen, stay) = polygon.each_range((parts, Vec::new()), |(seen, mut stay), (valid_from, valid_to, system_to)| {
            if part_stays(event.system_from.0, system_to.0) {
                let charge = reserve_row(event, memory)?;
                let mut part = event.clone();
                part.valid_time = Interval::new(valid_from, valid_to)?;
                stay.push((part, charge));
            }
            Ok((seen.with(system_to.0), stay))
        })?;
        parts = seen;
        for (part, charge) in stay {
            charges.push(charge);
            result.push(part);
        }
        Ok(())
    })?;
    let (behind, whole, parts) = resolution::same_time(false, whole, parts.staying());
    Ok(Found::SameTime { behind, whole, parts })
}
