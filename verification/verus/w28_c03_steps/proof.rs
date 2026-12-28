#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/timestamp.rs"]
pub mod timestamp;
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

#[path = "../../../rust/crates/typed-memory/src/durable/local/family/family_step.rs"]
mod family_step;
#[path = "../../../rust/crates/typed-memory/src/durable/local/family/manifest_step.rs"]
mod manifest_step;

#[path = "../../../rust/crates/fold-persisted/src/census/counted.rs"]
mod counted;
#[path = "../../../rust/crates/fold-persisted/src/persisted/history_step.rs"]
mod history_step;

mod laws;

fn main() {}
