#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/fold-persisted/src/history/definitions/line.rs"]
pub mod line;

#[path = "../../../rust/crates/fold-persisted/src/typed_columns/visibility.rs"]
mod visibility;

#[path = "../../../rust/crates/fold-persisted/src/typed_definition/envelope.rs"]
mod envelope;

#[path = "../../../rust/crates/fold-persisted/src/typed_cell/layout.rs"]
mod layout;

mod laws;

fn main() {}
