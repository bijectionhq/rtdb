use std::ops::ControlFlow;

use rtdb_storage_encoding::{time::EventHeader, id::Iid};
use rtdb_value::{error::{Anomaly, Result}, time::{Interval, TemporalBounds}, timestamp::Timestamp};

use super::cell_step::{Cell, Met, hides_older, shown_slice};

use crate::temporal::{CalculatorState, basis::Basis, validate_basis_cap};

/// A resolver for a single valid and system chronon that retains only the nearest valid-time breakpoints.
pub struct PointCell {
    bounds: TemporalBounds,
    clamp_valid_time: bool,
    iid: Option<Iid>,
    admitted: Option<CalculatorState>,
    cell: Cell,
}

impl PointCell {
    pub fn new(bounds: TemporalBounds, clamp_valid_time: bool) -> Option<Self> {
        super::steps::single_cell(bounds.valid_time.is_point(), bounds.system_time.is_point()).then(|| Self {
            bounds,
            clamp_valid_time,
            iid: None,
            admitted: None,
            cell: Cell::around(bounds.valid_time.lower().0),
        })
    }

    /// The caller checks erasure over the whole selected IID domain before releasing rows.
    pub fn new_with_basis(
        bounds: TemporalBounds,
        clamp_valid_time: bool,
        basis: Basis,
    ) -> Result<Option<Self>> {
        validate_basis_cap(bounds, basis)?;
        Ok(Self::new(bounds, clamp_valid_time).map(|mut cell| {
            cell.admitted = Some(CalculatorState::new(Some(bounds)).with_basis(basis));
            cell
        }))
    }

    pub fn resolve(&mut self, header: EventHeader) -> Result<ControlFlow<Option<TemporalBounds>>> {
        if !self.admit_point(&header)? { return Ok(ControlFlow::Continue(())); }
        self.cell.begin_version(self.iid == Some(header.iid));
        self.iid = Some(header.iid);
        let valid = (header.valid_time.lower().0, header.valid_time.upper().0);
        let met = self.cell.meet(header.op, header.system_from.0, self.bounds.system_time.upper().0, valid);
        self.point_result(header, met)
    }

    fn point_result(&self, header: EventHeader, met: Met) -> Result<ControlFlow<Option<TemporalBounds>>> {
        match met {
            Met::Next => Ok(ControlFlow::Continue(())),
            Met::Ends => Ok(ControlFlow::Break(None)),
            Met::Shown(part) => {
                let asked = self.bounds.valid_time;
                let (lower, upper) = shown_slice(self.clamp_valid_time, (asked.lower().0, asked.upper().0), part);
                Ok(ControlFlow::Break(Some(TemporalBounds {
                    valid_time: Interval::from_micros(lower, upper)?,
                    system_time: Interval::new(header.system_from, Timestamp::MAX)?,
                })))
            }
            Met::Refused => Err(Anomaly::from_code(crate::errors::ERASED_ASSERTION, "A selected assertion was erased")),
        }
    }

    fn admit_point(&mut self, header: &EventHeader) -> Result<bool> {
        if let Some(admitted) = &mut self.admitted {
            let step = admitted.classify(header)?;
            let applies = step.applies;
            admitted.advance(header, step);
            return Ok(applies);
        }
        Ok(true)
    }
}

/// Whether no version older than `header` can show anything of the row within `bounds`.
pub fn covers_history(header: EventHeader, bounds: TemporalBounds) -> bool {
    hides_older(
        header.op, header.system_from.0, (header.valid_time.lower().0, header.valid_time.upper().0),
        bounds.system_time.lower().0, (bounds.valid_time.lower().0, bounds.valid_time.upper().0),
    )
}
