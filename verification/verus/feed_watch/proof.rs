#![feature(proc_macro_hygiene)]

mod laws;
#[path = "../../../rust/crates/storage-encoding/src/stretch.rs"]
pub mod stretch;
#[path = "../../../rust/crates/adapter-feeds/src/read_progress/watched.rs"]
mod watched;
#[path = "../../../rust/crates/adapter-feeds/src/read_progress/watch_step.rs"]
mod watch_step;
#[path = "../../../rust/crates/adapter-feeds/src/read_progress/wake_step.rs"]
mod wake_step;

fn main() {}
