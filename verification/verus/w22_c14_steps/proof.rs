#![feature(proc_macro_hygiene)]

extern crate self as rtdb_store;

#[path = "../../../rust/crates/store/src/register/exchange.rs"]
mod exchange;
pub mod register {
    pub use crate::exchange::Ruling;
}
#[path = "../../../rust/crates/scalar/src/ordered_hex/fixed.rs"]
mod fixed;
#[path = "../../../rust/crates/cell-registers/src/records/receipt_write_step.rs"]
mod receipt_write_step;
#[path = "../../../rust/crates/log/src/append_capacity_step.rs"]
mod append_capacity_step;
#[path = "../../../rust/crates/tx/src/transact/checked_step.rs"]
mod checked_step;
#[path = "../../../rust/crates/blob/src/publish_step.rs"]
mod publish_step;
#[path = "../../../rust/crates/fold-persisted/src/history/global_generations_step.rs"]
mod global_generations_step;

#[path = "../../../rust/crates/text/src/score/counts.rs"]
mod counts;

mod laws;

fn main() {}
