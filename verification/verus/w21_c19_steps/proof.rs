#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/adapter-api/src/evidence/database_end_step.rs"]
mod database_end_step;
#[path = "../../../rust/crates/adapter-api/src/evidence/member_read_step.rs"]
mod member_read_step;
#[path = "../../../rust/crates/query-operators/src/sort/flat_order_step.rs"]
mod flat_order_step;
#[path = "../../../rust/crates/query-scan/src/fragment_step.rs"]
mod fragment_step;
#[path = "../../../rust/crates/fold-persisted/src/census/timeline_step.rs"]
mod timeline_step;
#[path = "../../../rust/crates/fold-persisted/src/history/address_history_step.rs"]
mod address_history_step;

mod laws;

fn main() {}
