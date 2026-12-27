#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/shadow-pager/src/device/device_step.rs"]
mod device_step;
#[path = "../../../rust/crates/vlog/src/manifest/manifest_step.rs"]
mod manifest_step;
#[path = "../../../rust/crates/typed/src/suspension/recovery/recovery_step.rs"]
mod recovery_step;

mod laws;

fn main() {}
