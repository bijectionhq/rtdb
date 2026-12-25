#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/log/src/segment_continuity/cold_install.rs"]
pub mod cold_install;

mod laws;

fn main() {}
