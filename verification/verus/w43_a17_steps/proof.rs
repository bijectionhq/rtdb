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

extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/lex.rs"]
pub mod lex;

#[path = "../../../rust/crates/scalar/src/byte_order_keys.rs"]
pub mod byte_order_keys;
#[path = "../../../rust/crates/scalar/src/lex_native.rs"]
pub mod lex_native;

#[path = "../../../rust/crates/scalar/src/key_bounds.rs"]
pub mod key_bounds;
#[path = "../../../rust/crates/value/src/key_range.rs"]
pub mod key_range;

#[path = "../../../rust/crates/trust/src/rights/grant_step.rs"]
mod grant_step;
#[path = "../../../rust/crates/trust/src/rights/set.rs"]
mod set;
#[path = "../../../rust/crates/trust/src/rights/write_step.rs"]
mod write_step;
mod rights { pub use crate::set::{Right, RightSet}; }

#[path = "../../../rust/crates/trust/src/capability/narrowing.rs"]
mod narrowing;

mod laws;

fn main() {}
