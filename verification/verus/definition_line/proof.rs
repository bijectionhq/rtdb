#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/fold-persisted/src/history/definitions/line.rs"]
pub mod line;

#[path = "../../../rust/crates/fold-persisted/src/typed_columns/visibility.rs"]
mod visibility;

mod laws;

fn main() {}
