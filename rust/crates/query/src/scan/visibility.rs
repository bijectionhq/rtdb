use std::ops::ControlFlow;

use rtdb_types::{Anomaly, EventHeader, EventOp, Iid, Interval, Result, TemporalBounds, Timestamp};

pub(super) fn covers_history(header: EventHeader, bounds: TemporalBounds) -> bool {
    header.op == EventOp::Erase
        || (header.system_from <= bounds.system_time.lower()
            && header.valid_time.lower() <= bounds.valid_time.lower()
            && header.valid_time.upper() >= bounds.valid_time.upper())
}

pub(crate) struct AsOfResolver {
    bounds: TemporalBounds,
    clamp_valid_time: bool,
    iid: Option<Iid>,
    left: Timestamp,
    right: Timestamp,
}

impl AsOfResolver {
    pub(crate) fn new(bounds: TemporalBounds, clamp_valid_time: bool) -> Option<Self> {
        (bounds.valid_time.is_point() && bounds.system_time.is_point()).then_some(Self {
            bounds,
            clamp_valid_time,
            iid: None,
            left: Timestamp::MIN,
            right: Timestamp::MAX,
        })
    }

    pub(crate) fn resolve(
        &mut self,
        header: EventHeader,
    ) -> Result<ControlFlow<Option<TemporalBounds>>> {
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
        // Until an event covers the point, the ceiling there is open and only its nearest breakpoints matter.
        if !valid.is_empty() {
            if valid.upper() <= point {
                self.left = self.left.max(valid.upper());
            } else {
                self.right = self.right.min(valid.lower());
            }
        }
        Ok(ControlFlow::Continue(()))
    }
}
