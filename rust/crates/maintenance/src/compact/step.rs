use std::{collections::BTreeMap, sync::Arc};

use rtdb_columnar::{MemoryBudget, MemoryReservation};
use rtdb_format::data::{EncodedEvent, PageEvent};
use rtdb_temporal::AdmittedPolygonCalculator;
use rtdb_types::{EventOp, EventPosition, Iid, Interval, Result, Timestamp};

use super::{super::row_bytes, horizon_step::system_cell_closed};

pub(in crate::merge) struct MergeStep<'a>(Mode<'a>);

enum Mode<'a> {
    Owned {
        previous: Option<(Iid, EventPosition)>,
    },
    Temporal {
        states: EntityStates<'a, AdmittedPolygonCalculator>,
        horizon: Option<Timestamp>,
    },
}

impl<'a> MergeStep<'a> {
    pub(in crate::merge) fn new(positioned_history: bool, horizon: Option<Timestamp>) -> Self {
        if positioned_history {
            Self(Mode::Owned { previous: None })
        } else {
            Self(Mode::Temporal {
                states: EntityStates::new(),
                horizon,
            })
        }
    }

    pub(in crate::merge) fn visit(
        &mut self,
        event: &'a PageEvent,
        same_time_erase: impl FnOnce() -> bool,
        memory: &Arc<MemoryBudget>,
    ) -> Result<Option<Timestamp>> {
        let (mut recency, superseded) = match &mut self.0 {
            Mode::Owned { previous } => {
                if event.op == EventOp::Erase {
                    return Err(crate::invalid(
                        "Owned erasure requires its ordered custody successor",
                    ));
                }
                let coordinate = event.position.map(|position| (event.iid, position));
                // The receiver checks the contents of every occurrence at
                // this coordinate before it can select the replacement.
                if coordinate.is_some() && *previous == coordinate {
                    return Ok(None);
                }
                *previous = coordinate;
                (Timestamp::MAX, false)
            }
            Mode::Temporal { states, horizon } => {
                let calculator = states.get(event, memory, || {
                    AdmittedPolygonCalculator::new(None, Arc::clone(memory))
                })?;
                let Some(bounds) = calculator.visit(&event.header(), |polygon| {
                    let superseded = horizon.is_some_and(|horizon| {
                        polygon.ranges().all(|(lower, upper, system_to)| {
                            system_cell_closed(lower.0, upper.0, system_to.0, horizon.0)
                        })
                    });
                    Ok((polygon.recency(), superseded))
                })?
                else {
                    return Ok(None);
                };
                bounds
            }
        };
        let marker = event.op == EventOp::Erase || same_time_erase();
        if superseded && !marker {
            return Ok(None);
        }
        // Keep a same-time cohort together while file precedence can resolve its operation order.
        if marker {
            recency = Timestamp::MAX;
        } else if event.position.is_some()
            || event.commit_position != 0
            || event.op == EventOp::Redacted
        {
            recency = recency.max(event.system_from);
        }
        Ok(Some(recency))
    }
}

/// Page and trie order use IID, then descending system time. Each complete
/// key within the current physical bucket owns its temporal state.
struct EntityStates<'a, State> {
    bucket: Option<Iid>,
    plain: Option<State>,
    keyed: BTreeMap<&'a [u8], (State, Arc<MemoryReservation>)>,
}

impl<'a, State> EntityStates<'a, State> {
    fn new() -> Self {
        Self {
            bucket: None,
            plain: None,
            keyed: BTreeMap::new(),
        }
    }

    fn get(
        &mut self,
        event: &'a PageEvent,
        memory: &Arc<MemoryBudget>,
        init: impl FnOnce() -> State,
    ) -> Result<&mut State> {
        if self.bucket != Some(event.iid) {
            self.plain = None;
            self.keyed.clear();
            self.bucket = Some(event.iid);
        }
        let Some(key) = event.entity_key() else {
            return Ok(self.plain.get_or_insert_with(init));
        };
        match self.keyed.entry(key) {
            std::collections::btree_map::Entry::Occupied(entry) => Ok(&mut entry.into_mut().0),
            std::collections::btree_map::Entry::Vacant(entry) => {
                let charge = memory.reserve(std::mem::size_of::<State>() + 512)?;
                Ok(&mut entry.insert((init(), charge)).0)
            }
        }
    }
}

struct SameTimeState {
    calculator: AdmittedPolygonCalculator,
    system_from: Option<Timestamp>,
    erased: bool,
}

pub(in crate::merge) fn needs_same_time_resolution(events: &[PageEvent]) -> bool {
    events.windows(2).any(|pair| pair[0].iid >= pair[1].iid)
        || events.iter().any(|event| {
            event.op == EventOp::Erase
                || event.valid_time.is_empty()
                || event.system_from == Timestamp::MAX
        })
}

pub(in crate::merge) fn resolve_same_time(
    events: &[PageEvent],
    memory: &Arc<MemoryBudget>,
) -> Result<(Vec<PageEvent>, Vec<Arc<MemoryReservation>>)> {
    let mut result = Vec::new();
    let mut charges = Vec::new();
    let mut states = EntityStates::new();
    for event in events {
        let state = states.get(event, memory, || SameTimeState {
            calculator: AdmittedPolygonCalculator::new(None, Arc::clone(memory)),
            system_from: None,
            erased: false,
        })?;
        if state.erased {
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
    }
    Ok((result, charges))
}
