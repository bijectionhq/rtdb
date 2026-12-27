#![feature(proc_macro_hygiene)]

extern crate self as rtdb_store;

#[path = "../../../rust/crates/store/src/register/exchange.rs"]
mod exchange;
pub mod register {
    pub use crate::exchange::Ruling;
}

#[path = "../../../rust/crates/cell-registers/src/records/control_members/control_members_step.rs"]
mod standing;
#[path = "../../../rust/crates/cell-registers/src/records/roster_step.rs"]
mod roster_step;
#[path = "../../../rust/crates/cell-registers/src/records/member_end_step.rs"]
mod member_end_step;
mod control_members_step;

#[path = "../../../rust/crates/ipc/src/record_spans_step.rs"]
mod record_spans_step;
#[path = "../../../rust/crates/sql/src/syntax_walk_step.rs"]
mod syntax_walk_step;
#[path = "../../../rust/crates/query/src/trace_step.rs"]
mod trace_step;
#[path = "../../../rust/crates/typed-model/src/read/series_step.rs"]
mod series_step;
#[path = "../../../rust/crates/erasure/src/storage_step.rs"]
mod storage_step;

mod laws;

fn main() {}
