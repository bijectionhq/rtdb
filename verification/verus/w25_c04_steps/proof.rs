#![feature(proc_macro_hygiene)]

extern crate self as rtdb_store;

#[path = "../../../rust/crates/store/src/register/exchange.rs"]
mod exchange;
pub mod register {
    pub use crate::exchange::Ruling;
}

#[path = "../../../rust/crates/cell-records/src/records/kek_order_step.rs"]
mod kek_order_step;

#[path = "../../../rust/crates/text/src/score/operand_step.rs"]
mod operand_step;
#[path = "../../../rust/crates/erasure/src/passes/collection/root_objects/root_objects_step.rs"]
mod root_objects_step;
#[path = "../../../rust/crates/fold-persisted/src/live/transaction/placement/placement_step.rs"]
mod placement_step;
#[path = "../../../rust/crates/tx/src/family/refusal/refusal_step.rs"]
mod refusal_step;
#[path = "../../../rust/crates/typed/src/read/first_expiry/first_expiry_step.rs"]
mod first_expiry_step;

mod laws;

fn main() {}
