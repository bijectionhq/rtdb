#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;
#[path = "../../../rust/crates/value/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/value/src/interval_step.rs"]
pub mod interval_step;
#[path = "../../../rust/crates/value/src/time/interval.rs"]
pub mod interval;

// Admission observes the refusal code. The in-place contract also checks
// the kind, context and diagnostics of the full anomaly.
pub mod errors {
    pub enum Code { InvalidTemporalRange, TimeOverflow }
    pub use Code::InvalidTemporalRange as INVALID_TEMPORAL_RANGE;
}

pub mod error {
    use crate::errors::Code;
    use vstd::prelude::*;

    pub type Result<T> = std::result::Result<T, Anomaly>;
    pub struct Anomaly(pub Code);

    verus! {
    impl Anomaly {
        pub open spec fn raised_by(self, code: Code) -> bool { self.0 == code }
    }
    }
}

pub mod time {
    pub use crate::interval::Interval;
    use crate::{error::{Anomaly, Result}, errors::INVALID_TEMPORAL_RANGE, timestamp::Timestamp};
    use vstd::prelude::*;

    verus! {
    fn reversed_range() -> (out: Anomaly)
        ensures out.raised_by(INVALID_TEMPORAL_RANGE),
    {
        Anomaly(INVALID_TEMPORAL_RANGE)
    }

    impl Interval {
        pub fn new(lower: Timestamp, upper: Timestamp) -> (out: Result<Self>)
            ensures
                lower.0 <= upper.0 ==> (out matches Ok(range) && range.ends() == (lower.0, upper.0)),
                lower.0 > upper.0 ==> (out matches Err(reason) && reason.raised_by(INVALID_TEMPORAL_RANGE)),
        {
            Self::ordered(lower, upper, reversed_range)
        }
    }
    }
}

#[path = "../../../rust/crates/tx-contract/src/valid_time/admission.rs"]
mod admission;
#[path = "../../../rust/crates/tx-contract/src/valid_time/written.rs"]
pub mod written;

mod laws;

fn main() {}
