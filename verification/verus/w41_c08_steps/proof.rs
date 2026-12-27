#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/cell/src/maintenance/due_queue/due_queue_w41_step.rs"]
mod due_queue_w41_step;
#[path = "../../../rust/crates/xtql/src/embedded/embedded_w41_step.rs"]
mod embedded_w41_step;
#[path = "../../../rust/crates/typed-model/src/query/query_w41_step.rs"]
mod query_w41_step;
#[path = "../../../rust/crates/tx/src/transact/adapter_resolve/rows/rows_w41_step.rs"]
mod rows_w41_step;
#[path = "../../../rust/crates/cell/src/lifecycle/seats/seats_w41_step.rs"]
mod seats_w41_step;

mod laws;

fn main() {}
