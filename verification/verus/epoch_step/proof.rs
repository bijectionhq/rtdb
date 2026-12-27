#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/value/src/table_versions/advance_step.rs"]
mod advance_step;
#[path = "../../../rust/crates/value/src/table_versions/compare_step.rs"]
mod compare_step;
#[path = "../../../rust/crates/value/src/cut_selection.rs"]
mod cut_selection;
mod laws;

fn main() {}
