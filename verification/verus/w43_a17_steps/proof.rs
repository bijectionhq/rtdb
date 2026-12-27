#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/value/src/calendar/civil_date.rs"]
pub mod civil_date;

#[path = "../../../rust/crates/value/src/logical/time_unit.rs"]
pub mod time_unit;

pub mod calendar {
    #[cfg(verus_keep_ghost)]
    pub use crate::civil_date::in_calendar;
}

pub mod logical {
    pub use crate::time_unit::TimeUnit;
    #[cfg(verus_keep_ghost)]
    pub use crate::time_unit::units;
}

#[path = "../../../rust/crates/value/src/coercion.rs"]
pub mod coercion;

#[path = "../../../rust/crates/value/src/outcome.rs"]
pub mod outcome;
#[path = "../../../rust/crates/value/src/error/kind.rs"]
pub mod kind;
use kind::Overload;

#[path = "../../../rust/crates/value/src/client_input_w43_step.rs"]
mod client_input_w43_step;
#[path = "../../../rust/crates/value/src/error_w43_step.rs"]
mod error_w43_step;

mod laws;

fn main() {}
