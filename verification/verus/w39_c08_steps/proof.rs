#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/client-api/src/archive/archive_step.rs"]
mod archive_step;
#[path = "../../../rust/crates/client/src/admin/admin_step.rs"]
mod admin_step;
#[path = "../../../rust/crates/client/src/window_step.rs"]
mod window_step;
#[path = "../../../rust/crates/client/src/window/window_w39_step.rs"]
mod window_w39_step;
#[path = "../../../rust/crates/host/src/head_objects/head_objects_step.rs"]
mod head_objects_step;

mod laws;

fn main() {}
