#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/writer/src/pipeline/writer/append/append_w41_step.rs"]
mod append_w41_step;
#[path = "../../../rust/crates/cell/src/head_access/floors/floors_w41_step.rs"]
mod floors_w41_step;
#[path = "../../../rust/crates/log/src/segment_log/segment_log_w41_step.rs"]
mod segment_log_w41_step;
#[path = "../../../rust/crates/value/src/column_type/column_type_w41_step.rs"]
mod column_type_w41_step;
#[path = "../../../rust/crates/cell/src/lifecycle/acts/reads/reads_w41_step.rs"]
mod reads_w41_step;
#[path = "../../../rust/crates/deploy/src/providers/key_home/key_home_w41_step.rs"]
mod key_home_w41_step;
#[path = "../../../rust/crates/identity/src/key/key_w41_step.rs"]
mod key_w41_step;
#[path = "../../../rust/crates/tx/src/transact/adapter_resolve/deadlines/deadlines_w41_step.rs"]
mod deadlines_w41_step;
#[path = "../../../rust/crates/typed/src/summary_witness/summary_witness_w41_step.rs"]
mod summary_witness_w41_step;

mod laws;

fn main() {}
