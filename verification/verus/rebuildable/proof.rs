#![feature(proc_macro_hygiene)]

#[derive(Clone, Copy)]
pub struct Db(pub u128);

pub enum LineagePolicy { Mutable, Immutable }

#[path = "../../../rust/crates/cell-registers/src/records/rebuildable.rs"]
mod rebuildable;

fn main() {}
