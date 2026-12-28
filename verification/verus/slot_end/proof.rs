#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;
extern crate self as rtdb_domain;

#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
pub mod coord;

#[path = "../../../rust/crates/fold-persisted/src/persisted/timeseries_store/slot_end.rs"]
mod slot_end;
use slot_end::SlotEnd;

#[path = "../../../rust/crates/domain/src/cut_selection.rs"]
pub mod cut_selection;
#[path = "../../../rust/crates/fold-persisted/src/persisted/timeseries_store/admitted_cut.rs"]
mod admitted_cut;

#[path = "../../../rust/crates/fold-persisted/src/persisted/timeseries_store/sample_retention/displaced.rs"]
mod displaced;

mod laws;

fn main() {}
