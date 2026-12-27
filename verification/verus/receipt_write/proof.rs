#![feature(proc_macro_hygiene)]

extern crate self as rtdb_store;

#[path = "../../../rust/crates/store/src/register/exchange.rs"]
mod exchange;
pub mod register {
    pub use crate::exchange::Ruling;
}

#[path = "../../../rust/crates/cell-registers/src/records/receipt_write_step.rs"]
mod receipt_write_step;

mod laws;

fn main() {}
