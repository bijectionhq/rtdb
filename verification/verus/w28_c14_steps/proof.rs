#![feature(proc_macro_hygiene)]

extern crate self as rtdb_store;

#[path = "../../../rust/crates/store/src/register/exchange.rs"]
mod exchange;
pub mod register {
    pub use crate::exchange::Ruling;
}

#[path = "../../../rust/crates/query/src/definition_step.rs"]
mod definition_step;
#[path = "../../../rust/crates/query/src/registry_step.rs"]
mod registry_step;
#[path = "../../../rust/crates/query/src/definition_search_step.rs"]
mod definition_search_step;
#[path = "../../../rust/crates/cell-registers/src/records/admission_floor_step.rs"]
mod admission_floor_step;
#[path = "../../../rust/crates/cell-registers/src/records/store_admission/store_admission_step.rs"]
mod store_admission_step;
#[path = "../../../rust/crates/history/src/change_positions/positions_step.rs"]
mod positions_step;
#[path = "../../../rust/crates/host-config/src/spec/listener_step.rs"]
mod listener_step;

mod laws;

fn main() {}
