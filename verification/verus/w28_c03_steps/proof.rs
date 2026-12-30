#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/scalar/src/lawful_keys.rs"]
mod lawful_keys;
#[path = "../../../rust/crates/scalar/src/timestamp_order.rs"]
mod timestamp_order;
#[path = "../../../rust/crates/storage-encoding/src/calendar/civil_date.rs"]
pub mod civil_date;
#[path = "../../../rust/crates/storage-encoding/src/logical/time_unit.rs"]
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
#[path = "../../../rust/crates/storage-encoding/src/coercion.rs"]
pub mod coercion;
#[path = "../../../rust/crates/storage-encoding/src/errors_step.rs"]
mod errors_step;

#[path = "../../../rust/crates/fold-persisted/src/census/counted.rs"]
mod counted;
#[path = "../../../rust/crates/fold-persisted/src/persisted/history_step.rs"]
mod history_step;

mod laws;

fn main() {}
