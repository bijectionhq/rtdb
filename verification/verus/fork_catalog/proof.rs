#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/fold-persisted/src/durable_roots/fork_catalog.rs"]
mod fork_catalog;

#[path = "../../../rust/crates/frame-evidence/src/frame_header/version_line.rs"]
mod version_line;

mod laws;

fn main() {}
