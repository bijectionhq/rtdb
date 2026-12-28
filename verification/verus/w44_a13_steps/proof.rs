#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/storage-encoding/src/logical/time_unit.rs"]
pub mod time_unit;
#[path = "../../../rust/crates/storage-encoding/src/logical/scalar_type.rs"]
pub mod scalar_type;

pub mod logical {
    pub use crate::scalar_type::{IntervalUnit, ScalarType};
    pub use crate::time_unit::TimeUnit;
}

#[path = "../../../rust/crates/storage-encoding/src/held.rs"]
mod held;
#[path = "../../../rust/crates/storage-encoding/src/value/value_step.rs"]
mod value_step;
#[path = "../../../rust/crates/storage-encoding/src/value/value_w44_step.rs"]
mod value_w44_step;

mod laws;

fn main() {}
