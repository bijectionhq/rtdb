#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/database/src/serving/feed_wait.rs"]
pub mod feed_wait;

#[path = "../../../rust/crates/database/src/read_progress/watched.rs"]
pub mod watched;

mod laws;

fn main() {}
