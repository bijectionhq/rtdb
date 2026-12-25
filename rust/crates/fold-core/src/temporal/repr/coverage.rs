use std::sync::Arc;

use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_value::{error::{Anomaly, Result}, time::{EventHeader, EventOp, Interval, TemporalBounds}, valid_coverage::ValidCoverage};

use crate::temporal::{CalculatorState, basis::Basis, ceiling_size};

/// At a fixed system-time cut, each eligible overwrite hides its entire valid-time interval.
pub(crate) struct Coverage {
    state: CalculatorState<()>,
    covered: ValidCoverage,
    capacity: usize,
    _reservation: Option<Arc<MemoryReservation>>,
    memory: Arc<MemoryBudget>,
}

impl Coverage {
    pub(crate) fn new(bounds: TemporalBounds, memory: Arc<MemoryBudget>) -> Self {
        Self {
            state: CalculatorState::new(Some(bounds)),
            covered: ValidCoverage::new(),
            capacity: 0,
            _reservation: None,
            memory,
        }
    }

    pub(crate) fn with_basis(mut self, basis: Basis) -> Self {
        self.state = self.state.with_basis(basis);
        self
    }

    /// Reserves room for `required` runs. The first run needs none.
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
            .checked_mul(std::mem::size_of::<(i64, i64)>())
            .and_then(|bytes| bytes.checked_add(256))
            .ok_or_else(ceiling_size)?;
        let reservation = self.memory.reserve(bytes)?;
        let mut room = Vec::new();
        room.try_reserve_exact(capacity).map_err(|error| {
            Anomaly::from_code(crate::errors::ALLOCATION_FAILED, error.to_string())
        })?;
        self.covered.move_into(room);
        self.capacity = capacity;
        self._reservation = Some(reservation);
        Ok(())
    }

    /// Emits the slices of valid time that no newer version of the row defines, then takes the version.
    pub(crate) fn visit(
        &mut self,
        header: &EventHeader,
        mut emit: impl FnMut(Interval) -> Result<()>,
    ) -> Result<()> {
        let step = self.state.classify(header)?;
        if !step.same_entity { self.covered.clear(); }
        let valid = header.valid_time;
        if !step.applies || header.op == EventOp::Erase || valid.is_empty() {
            self.state.advance(header, step);
            return Ok(());
        }
        let (lower, upper) = (valid.lower().0, valid.upper().0);
        let place = self.covered.joins(lower, upper);
        self.admit(self.covered.count() - (place.1 - place.0) + 1)?;
        let result = (|| {
            let mut from = lower;
            while let Some((start, end)) = self.covered.first_uncovered(from, upper) {
                emit(Interval::from_micros(start, end)?)?;
                from = end;
            }
            Ok(())
        })();
        self.covered.cover_at(lower, upper, place);
        self.state.advance(header, step);
        result
    }
}
