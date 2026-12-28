#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

extern crate self as rtdb_scalar;
extern crate self as rtdb_storage_encoding;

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
    pub use crate::decimal_join;
}

#[path = "../../../rust/crates/storage-encoding/src/logical/decimal_join.rs"]
pub mod decimal_join;

#[path = "../../../rust/crates/storage-encoding/src/coercion.rs"]
pub mod coercion;

#[path = "../../../rust/crates/scalar/src/arithmetic.rs"]
pub mod arithmetic;

#[path = "../../../rust/crates/scalar/src/division.rs"]
pub mod division;

#[path = "../../../rust/crates/storage-encoding/src/widening.rs"]
pub mod widening;

#[path = "../../../rust/crates/lang/src/common_type.rs"]
pub mod common_type;

#[path = "../../../rust/crates/scalar/src/decimal_shape.rs"]
pub mod decimal_shape;

#[path = "../../../rust/crates/lang/src/operator_type.rs"]
pub mod operator_type;

fn main() {}
