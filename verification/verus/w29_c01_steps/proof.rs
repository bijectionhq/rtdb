#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/adapter-api/src/evidence/routes/step.rs"]
mod routes_step;
#[path = "../../../rust/crates/log/src/segment_log/segment_log_w29_step.rs"]
mod segment_log_w29_step;
#[path = "../../../rust/crates/text-epochs/src/epochs/epochs_w29_step.rs"]
mod epochs_w29_step;
#[path = "../../../rust/crates/tx/src/transact/decide/decide_w29_step.rs"]
mod decide_w29_step;
#[path = "../../../rust/crates/storage-encoding/src/sql_time/sql_time_w29_step.rs"]
mod sql_time_w29_step;

mod laws;

fn main() {}
