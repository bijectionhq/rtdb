#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/cell/src/maintenance/due_queue/due_queue_w34_step.rs"]
mod due_queue_w34_step;
#[path = "../../../rust/crates/catalog/src/publish/publish_w34_step.rs"]
mod publish_w34_step;
#[path = "../../../rust/crates/embedded/src/journal/journal_w34_step.rs"]
mod journal_w34_step;
#[path = "../../../rust/crates/query/src/sections/query/fuse/fuse_w34_step.rs"]
mod fuse_w34_step;
#[path = "../../../rust/crates/read/src/query/fuse_step.rs"]
mod fuse_step;

mod laws;

fn main() {}
