#![feature(proc_macro_hygiene)]

#[derive(Clone, Copy)]
pub struct Db(pub u128);

#[path = "../../../rust/crates/cell-registers/src/records/rebuildable.rs"]
mod rebuildable;

fn main() {}
