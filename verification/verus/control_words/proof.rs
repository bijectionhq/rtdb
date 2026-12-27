#![feature(proc_macro_hygiene)]

extern crate self as rtdb_store;

#[path = "../../../rust/crates/store/src/register/exchange.rs"]
mod exchange;
pub mod register {
    pub use crate::exchange::Ruling;
}

#[path = "../../../rust/crates/cell-registers/src/records/roster_step.rs"]
mod roster_step;
#[path = "../../../rust/crates/cell-registers/src/records/admission_floor_step.rs"]
mod admission_floor_step;
#[path = "../../../rust/crates/cell-registers/src/records/kek_order_step.rs"]
mod kek_order_step;

mod laws;

fn main() {}
