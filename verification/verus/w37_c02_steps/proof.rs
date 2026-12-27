#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/derivation/src/checkpoint/checkpoint_w37_step.rs"]
mod checkpoint_w37_step;
#[path = "../../../rust/crates/local-log/src/sim_fs/sim_fs_step.rs"]
mod sim_fs_step;
#[path = "../../../rust/crates/blob/src/upload/upload_step.rs"]
mod upload_step;

mod laws;

fn main() {}
