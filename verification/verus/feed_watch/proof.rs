#![feature(proc_macro_hygiene)]

mod laws;
#[path = "../../../rust/crates/database/src/read_progress/watched.rs"]
mod watched;
#[path = "../../../rust/crates/database/src/read_progress/watch_step.rs"]
mod watch_step;

fn main() {}
