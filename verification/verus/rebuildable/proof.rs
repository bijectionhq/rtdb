#![feature(proc_macro_hygiene)]

#[derive(Clone, Copy)]
pub struct Db(pub u128);

pub enum DatabaseClass { Data, Ledger }

#[path = "../../../rust/crates/cell-records/src/records/rebuildable.rs"]
mod rebuildable;

fn main() {}
