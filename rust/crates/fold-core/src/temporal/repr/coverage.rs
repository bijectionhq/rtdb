use std::sync::Arc;

use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_storage_encoding::{time::{EventHeader, EventOp}, valid_coverage::ValidCoverage};
use rtdb_value::{error::{Anomaly, Result}, time::TemporalBounds};

use crate::temporal::{CalculatorState, basis::Basis, ceiling_size, shown_step::{Asked, each_uncovered}, temporal_step};

use super::steps;

/// At a fixed system-time cut, each eligible overwrite hides its entire valid-time interval.
pub(crate) struct Coverage {
    state: CalculatorState,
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
        if !steps::reserve_runs(required, self.capacity) {
            return Ok(());
        }
        let capacity = temporal_step::grown_capacity(self.capacity, required).ok_or_else(ceiling_size)?;
        let bytes = temporal_step::allocation_bytes(capacity, std::mem::size_of::<(i64, i64)>())
            .ok_or_else(ceiling_size)?;
        let reservation = self.memory.reserve(bytes)?;
        let mut room = Vec::new();
        room.try_reserve_exact(capacity).map_err(|error| {
            Anomaly::from_code(rtdb_value::errors::ALLOCATION_FAILED, error.to_string())
        })?;
        self.covered.move_into(room);
        self.capacity = capacity;
        self._reservation = Some(reservation);
        Ok(())
    }

    /// Hands `step` what `asked` shows of the valid time that no newer version of the row defines, then takes the version.
    pub(in crate::temporal) fn visit<A>(
        &mut self, header: &EventHeader, asked: Asked, start: A, step: impl Fn(A, TemporalBounds) -> Result<A>,
    ) -> Result<A> {
        let met = self.state.classify(header)?;
        if !met.same_entity { self.covered.clear(); }
        let valid = header.valid_time;
        if !steps::adds_coverage(met.applies, header.op == EventOp::Erase, valid.is_empty()) {
            self.state.advance(header, met);
            return Ok(start);
        }
        let (lower, upper) = (valid.lower().0, valid.upper().0);
        let place = self.covered.joins(lower, upper);
        self.admit(steps::runs_after_join(self.covered.count(), place))?;
        let result = each_uncovered(&self.covered, asked, start, step);
        self.covered.cover_at(lower, upper, place);
        self.state.advance(header, met);
        result
    }
}
