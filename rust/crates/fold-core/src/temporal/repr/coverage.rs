use std::sync::Arc;

use {rtdb_value::{error::{Anomaly, Result}, time::{EventHeader, EventOp, Interval, TemporalBounds}}, rtdb_budget::memory::{MemoryBudget, MemoryReservation}};

use super::steps::{join_connected, separated};

use crate::temporal::{CalculatorState, basis::Basis, ceiling_size};

/// At a fixed system-time cut, each eligible overwrite hides its entire valid-time interval.
pub(crate) struct Coverage {
    state: CalculatorState<()>,
    first: Option<Interval>,
    spans: Vec<Interval>,
    capacity: usize,
    _reservation: Option<Arc<MemoryReservation>>,
    memory: Arc<MemoryBudget>,
}

impl Coverage {
    pub(crate) fn new(bounds: TemporalBounds, memory: Arc<MemoryBudget>) -> Self {
        Self {
            state: CalculatorState::new(Some(bounds)),
            first: None,
            spans: Vec::new(),
            capacity: 0,
            _reservation: None,
            memory,
        }
    }

    pub(crate) fn with_basis(mut self, basis: Basis) -> Self {
        self.state = self.state.with_basis(basis);
        self
    }

    fn spans(&self) -> &[Interval] {
        if self.first.is_some() {
            self.first.as_slice()
        } else {
            &self.spans
        }
    }

    fn admit(&mut self, required: usize) -> Result<()> {
        if required <= self.capacity.max(1) {
            return Ok(());
        }
        let capacity = self
            .capacity
            .checked_mul(2)
            .ok_or_else(ceiling_size)?
            .max(required);
        let bytes = capacity
            .checked_mul(std::mem::size_of::<Interval>())
            .and_then(|bytes| bytes.checked_add(256))
            .ok_or_else(ceiling_size)?;
        let reservation = self.memory.reserve(bytes)?;
        let mut spans = Vec::new();
        spans.try_reserve_exact(capacity).map_err(|error| {
            Anomaly::from_code(crate::errors::ALLOCATION_FAILED, error.to_string())
        })?;
        spans.extend_from_slice(&self.spans);
        self.spans = spans;
        self.capacity = capacity;
        self._reservation = Some(reservation);
        Ok(())
    }

    pub(crate) fn visit(
        &mut self,
        header: &EventHeader,
        mut emit: impl FnMut(Interval) -> Result<()>,
    ) -> Result<()> {
        let step = self.state.classify(header)?;
        if !step.same_entity {
            self.first = None;
            self.spans.clear();
        }
        let valid = header.valid_time;
        if !step.applies || header.op == EventOp::Erase || valid.is_empty() {
            self.state.advance(header, step);
            return Ok(());
        }
        let spans = self.spans();
        let from = spans.partition_point(|span| separated(span.upper().0, valid.lower().0));
        let reaching = spans.get(from..).unwrap_or_default();
        let connected = reaching.partition_point(|span| !separated(valid.upper().0, span.lower().0));
        let to = from + connected;
        let joined = reaching.get(..connected).unwrap_or_default();
        let merged = match (joined.first(), joined.last()) {
            (Some(first), Some(last)) => {
                let extent = (first.lower().0, last.upper().0);
                let (lower, upper) = join_connected((valid.lower().0, valid.upper().0), extent);
                Interval::from_micros(lower, upper)?
            }
            _ => valid,
        };
        self.admit(self.spans().len() - (to - from) + 1)?;
        let result = (|| {
            let mut lower = valid.lower();
            for span in self.spans().iter().take(to).skip(from) {
                if lower < span.lower() {
                    emit(Interval::new(lower, span.lower())?)?;
                }
                lower = lower.max(span.upper());
            }
            if lower < valid.upper() {
                emit(Interval::new(lower, valid.upper())?)?;
            }
            Ok(())
        })();
        if let Some(first) = self.first.take() {
            if from == to {
                self.spans.extend(if from == 0 {
                    [merged, first]
                } else {
                    [first, merged]
                });
            } else {
                self.first = Some(merged);
            }
        } else if self.spans.is_empty() {
            self.first = Some(merged);
        } else {
            drop(self.spans.splice(from..to, [merged]));
        }
        self.state.advance(header, step);
        result
    }
}
