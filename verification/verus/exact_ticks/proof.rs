#![feature(proc_macro_hygiene)]

extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/storage-encoding/src/logical/time_unit.rs"]
pub mod time_unit;

pub mod logical {
    pub use crate::time_unit::TimeUnit;
    #[cfg(verus_keep_ghost)]
    pub use crate::time_unit::units;
}

#[path = "../../../rust/crates/scalar/src/division.rs"]
pub mod division;
#[path = "../../../rust/crates/storage-encoding/src/exact_ticks.rs"]
pub mod exact_ticks;

fn main() {}
