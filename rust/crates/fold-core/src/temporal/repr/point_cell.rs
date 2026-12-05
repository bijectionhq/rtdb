use std::ops::ControlFlow;

use rtdb_value::{error::{Anomaly, Result}, time::{EventHeader, EventOp, Interval, TemporalBounds}, id::Iid, timestamp::Timestamp};

use super::steps::retain_uncovered;

use crate::temporal::{CalculatorState, basis::Basis, validate_basis_cap};

/// A resolver for a single valid and system chronon that retains only the nearest valid-time breakpoints.
pub struct PointCell {
    bounds: TemporalBounds,
    clamp_valid_time: bool,
    iid: Option<Iid>,
    admitted: Option<CalculatorState<()>>,
    left: Timestamp,
    right: Timestamp,
}

impl PointCell {
    pub fn new(bounds: TemporalBounds, clamp_valid_time: bool) -> Option<Self> {
        (bounds.valid_time.is_point() && bounds.system_time.is_point()).then_some(Self {
            bounds,
            clamp_valid_time,
            iid: None,
            admitted: None,
            left: Timestamp::MIN,
            right: Timestamp::MAX,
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
        if let Some(admitted) = &mut self.admitted {
            let step = admitted.classify(&header)?;
            let applies = step.applies;
            admitted.advance(&header, step);
            if !applies {
                return Ok(ControlFlow::Continue(()));
            }
        }
        if self.iid != Some(header.iid) {
            self.iid = Some(header.iid);
            self.left = Timestamp::MIN;
            self.right = Timestamp::MAX;
        }
        if header.op == EventOp::Erase {
            return Ok(ControlFlow::Break(None));
        }
        if header.system_from >= self.bounds.system_time.upper() {
            return Ok(ControlFlow::Continue(()));
        }

        let point = self.bounds.valid_time.lower();
        let valid = header.valid_time;
        if valid.contains(point) {
            let fragment = match header.op {
                EventOp::Put => Some(TemporalBounds {
                    valid_time: if self.clamp_valid_time {
                        self.bounds.valid_time
                    } else {
                        Interval::new(valid.lower().max(self.left), valid.upper().min(self.right))?
                    },
                    system_time: Interval::new(header.system_from, Timestamp::MAX)?,
                }),
                EventOp::Redacted => {
                    return Err(Anomaly::incorrect(
                        "rtdb.temporal/erased-assertion",
                        "A selected assertion was erased",
                    ));
                }
                EventOp::Delete | EventOp::Erase => None,
            };
            return Ok(ControlFlow::Break(fragment));
        }
        if !valid.is_empty() {
            let (left, right) = retain_uncovered(
                (self.left.0, self.right.0),
                (valid.lower().0, valid.upper().0),
                point.0,
            );
            self.left = Timestamp(left);
            self.right = Timestamp(right);
        }
        Ok(ControlFlow::Continue(()))
    }
}

pub fn covers_history(header: EventHeader, bounds: TemporalBounds) -> bool {
    header.op == EventOp::Erase
        || (header.system_from <= bounds.system_time.lower()
            && header.valid_time.lower() <= bounds.valid_time.lower()
            && header.valid_time.upper() >= bounds.valid_time.upper())
}
