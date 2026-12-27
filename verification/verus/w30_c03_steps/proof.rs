#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/lsm-compactor/src/manifest/manifest_step.rs"]
mod manifest_step;
#[path = "../../../rust/crates/uring-shell/src/sim_backend/sim_step.rs"]
mod sim_step;
#[path = "../../../rust/crates/shadow-pager/src/format/format_step.rs"]
mod format_step;

mod laws;

fn main() {}
