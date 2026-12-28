#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/storage-encoding/src/index_key_step.rs"]
mod index_key_step;
#[path = "../../../rust/crates/tx/src/transact/record_floor_step.rs"]
mod record_floor_step;
#[path = "../../../rust/crates/cell/src/maintenance/selected_move_step.rs"]
mod selected_move_step;
#[path = "../../../rust/crates/host/src/meters/untaken_jobs_step.rs"]
mod untaken_jobs_step;

mod laws;

fn main() {}
