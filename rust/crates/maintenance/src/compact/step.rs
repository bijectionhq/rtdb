use std::sync::Arc;

use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_format::event::{EncodedEvent, PageEvent};
use rtdb_fold_core::temporal::AdmittedPolygonCalculator;
use rtdb_value::{time::{EventOp, Interval}, id::Iid, error::Result, timestamp::Timestamp};

use super::{account::Tally, decision_step::{Disposition, emission}, horizon_step::system_cell_closed};
use crate::merge::row_bytes;

/// What a merge does with one event.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Fate {
    /// It goes to an output, current until this instant.
    Keep(Timestamp),
    /// An erase the merge read covers it.
    Marked,
    /// Versions before the horizon superseded it whole.
    Superseded,
}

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

    pub(crate) fn visit(
        &mut self,
        event: &PageEvent,
        same_time_erase: impl FnOnce() -> bool,
        memory: &Arc<MemoryBudget>,
    ) -> Result<Fate> {
        let calculator = self.states.get(event.iid, || {
            AdmittedPolygonCalculator::new(None, Arc::clone(memory))
        });
        let Some((mut recency, superseded)) = calculator.visit(&event.header(), |polygon| {
            let superseded = self.last_prunable_time.is_some_and(|last_prunable_time| {
                polygon.ranges().all(|(lower, upper, system_to)| {
                    system_cell_closed(lower.0, upper.0, system_to.0, last_prunable_time)
                })
            });
            Ok((polygon.recency(), superseded))
        })?
        else {
            return Ok(Fate::Marked);
        };
        let marker = event.op == EventOp::Erase || same_time_erase();
        // A same-time cohort needs one output while file precedence resolves its operation order.
        if event.position.is_some() {
            recency = recency.max(event.system_from);
        }
        // The merge has no marker-elision authority. Its inputs already carry the applied lineage mask.
        let visible = (!superseded || marker).then_some(if marker { i64::MAX } else { recency.0 });
        Ok(match emission(event.op == EventOp::Erase, event.header().version().transaction_version().0, None, false, visible) {
            Disposition::Current => Fate::Keep(Timestamp::MAX),
            Disposition::RouteAt(time) => Fate::Keep(Timestamp(time)),
            Disposition::MarkerBelow | Disposition::Masked | Disposition::Invisible => Fate::Superseded,
        })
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
        if self.current.as_ref().is_none_or(|(current, _)| *current != iid) {
            self.current = Some((iid, init()));
        }
        &mut self.current.as_mut().expect("The current IID has state").1
    }
}

struct SameTimeState {
    calculator: AdmittedPolygonCalculator,
    system_from: Option<Timestamp>,
    erased: bool,
}

pub(crate) fn needs_same_time_resolution(events: &[PageEvent]) -> bool {
    events.windows(2).any(|pair| pair[0].iid >= pair[1].iid)
        || events.iter().any(|event| {
            event.op == EventOp::Erase
                || event.valid_time.is_empty()
                || event.system_from == Timestamp::MAX
        })
}

/// `tally` counts the events that leave no row, and the rows an event leaves beyond its own.
pub(crate) fn resolve_same_time(
    events: &[PageEvent],
    memory: &Arc<MemoryBudget>,
    tally: &mut Tally,
) -> Result<(Vec<PageEvent>, Vec<Arc<MemoryReservation>>)> {
    let mut result = Vec::new();
    let mut charges = Vec::new();
    let mut states = EntityState::new();
    for event in events {
        let state = states.get(event.iid, || SameTimeState {
            calculator: AdmittedPolygonCalculator::new(None, Arc::clone(memory)),
            system_from: None,
            erased: false,
        });
        if state.erased {
            tally.marked += 1;
            continue;
        }
        let header = event.header();
        if state.system_from != Some(event.system_from) {
            state.calculator.reset();
            state.system_from = Some(event.system_from);
        }
        if header.op == EventOp::Erase {
            state.calculator.visit(&header, |_| Ok(()))?;
            state.erased = true;
            charges.push(
                memory.reserve(
                    row_bytes(event)?
                        .checked_mul(2)
                        .ok_or_else(|| crate::invalid("Resolved row allocation overflow"))?,
                )?,
            );
            let mut marker = event.clone();
            marker.valid_time = Interval::ALL;
            result.push(marker);
            continue;
        }
        let before = result.len();
        state.calculator.visit(&header, |polygon| {
            if header.position.is_some()
                || header.commit_position != 0
                || header.op == EventOp::Redacted
            {
                charges.push(
                    memory.reserve(
                        row_bytes(event)?
                            .checked_mul(2)
                            .ok_or_else(|| crate::invalid("Resolved row allocation overflow"))?,
                    )?,
                );
                result.push(event.clone());
                return Ok(());
            }
            for (valid_from, valid_to, system_to) in polygon.ranges() {
                if system_to > event.system_from {
                    charges.push(
                        memory.reserve(
                            row_bytes(event)?.checked_mul(2).ok_or_else(|| {
                                crate::invalid("Resolved row allocation overflow")
                            })?,
                        )?,
                    );
                    let mut event = event.clone();
                    event.valid_time = Interval::new(valid_from, valid_to)?;
                    result.push(event);
                }
            }
            Ok(())
        })?;
        match result.len() - before {
            0 => tally.overwritten += 1,
            rows => tally.split += rows as u64 - 1,
        }
    }
    Ok((result, charges))
}
