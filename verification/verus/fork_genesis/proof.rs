#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/value/src/coord/line.rs"]
mod line;
#[path = "../../../rust/crates/value/src/coord/cut.rs"]
mod cut;
pub mod coord {
    pub use crate::{cut::{Cut, DatabaseId, TimedCut}, line::{Lsn, Version, WriterEpoch}};
}

/// The refusals, whose words nobody reads here.
mod carried {
    use vstd::prelude::*;

    verus! {
    pub struct Anomaly(pub Vec<u8>);

    pub fn own_history() -> Anomaly { Anomaly(Vec::new()) }
    pub fn unfit_import() -> Anomaly { Anomaly(Vec::new()) }
    pub fn unknown_lineage_policy() -> Anomaly { Anomaly(Vec::new()) }
    pub fn unset_statement() -> Anomaly { Anomaly(Vec::new()) }
    pub fn imported_catalog() -> Anomaly { Anomaly(Vec::new()) }
    pub fn unsigned_cut() -> Anomaly { Anomaly(Vec::new()) }
    pub fn unsigned_cap() -> Anomaly { Anomaly(Vec::new()) }
    pub fn unopened_filter() -> Anomaly { Anomaly(Vec::new()) }
    }
}
use carried::{
    imported_catalog, own_history, unfit_import, unknown_lineage_policy,
    unopened_filter, unset_statement, unsigned_cap, unsigned_cut,
};
pub mod error {
    pub use crate::carried::Anomaly;
    pub type Result<T> = std::result::Result<T, Anomaly>;
}

#[path = "../../../rust/crates/history/src/lineage/statement.rs"]
mod statement;
#[path = "../../../rust/crates/history/src/lineage/imported.rs"]
mod imported;
#[path = "../../../rust/crates/history/src/lineage/birth.rs"]
mod birth;
#[path = "../../../rust/crates/history/src/lineage/fork_genesis.rs"]
mod fork_genesis;

mod laws;

fn main() {}
