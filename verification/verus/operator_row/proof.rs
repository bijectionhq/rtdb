#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/calendar/civil_date.rs"]
pub mod civil_date;

#[path = "../../../rust/crates/value/src/logical/time_unit.rs"]
pub mod time_unit;

#[path = "../../../rust/crates/value/src/logical/scalar_type.rs"]
pub mod scalar_type;

pub mod calendar {
    #[cfg(verus_keep_ghost)]
    pub use crate::civil_date::in_calendar;
}

pub mod logical {
    pub use crate::{decimal_join, scalar_type::{IntervalUnit, ScalarType}, time_unit::TimeUnit};
    #[cfg(verus_keep_ghost)]
    pub use crate::time_unit::units;
}

#[path = "../../../rust/crates/value/src/logical/decimal_join.rs"]
pub mod decimal_join;

#[path = "../../../rust/crates/value/src/extension/extension_type.rs"]
pub mod extension_type;

pub mod extension { pub use crate::extension_type::ExtensionType; }

#[path = "../../../rust/crates/value/src/decimal_storage.rs"]
pub mod decimal_storage;

#[path = "../../../rust/crates/value/src/coercion.rs"]
pub mod coercion;

#[path = "../../../rust/crates/scalar/src/arithmetic.rs"]
pub mod arithmetic;

#[path = "../../../rust/crates/value/src/widening.rs"]
pub mod widening;

#[path = "../../../rust/crates/scalar/src/division.rs"]
pub mod division;

#[path = "../../../rust/crates/value/src/held.rs"]
pub mod held;

#[path = "../../../rust/crates/value/src/column_type.rs"]
pub mod column_type;

#[path = "../../../rust/crates/value/src/scalar_table.rs"]
pub mod scalar_table;

#[path = "../../../rust/crates/lang/src/common_type.rs"]
pub mod common_type;

#[path = "../../../rust/crates/scalar/src/decimal_shape.rs"]
pub mod decimal_shape;

#[path = "../../../rust/crates/lang/src/declared_integers/leg.rs"]
pub mod declared_leg;

#[path = "../../../rust/crates/lang/src/integer_result.rs"]
pub mod integer_result;

#[path = "../../../rust/crates/lang/src/operator_type.rs"]
pub mod operator_type;

#[path = "../../../rust/crates/lang/src/operator_row.rs"]
pub mod operator_row;

mod laws;

fn main() {}
