#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/index/src/derive/moves.rs"]
pub mod moves;

#[path = "../../../rust/crates/index/src/derive/coverage.rs"]
mod coverage;
#[path = "../../../rust/crates/index/src/derive/timeline.rs"]
mod timeline;
#[path = "../../../rust/crates/index/src/derive/row_changes.rs"]
pub mod row_changes;

mod statement;

mod laws;

fn main() {}
