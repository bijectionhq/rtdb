#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/typed-model/src/changes/page_evidence_step.rs"]
mod page_evidence_step;
#[path = "../../../rust/crates/value/src/error/remedy_step.rs"]
mod remedy_step;
#[path = "../../../rust/crates/flight-sql/src/action_step.rs"]
mod action_step;
#[path = "../../../rust/crates/log/src/roll_lead_step.rs"]
mod roll_lead_step;
#[path = "../../../rust/crates/fold-persisted/src/read/partition_share/share.rs"]
mod share;

#[path = "../../../rust/crates/storage-encoding/src/id/placed.rs"]
mod placed;
#[path = "../../../rust/crates/storage-encoding/src/id/iid.rs"]
mod iid;
#[path = "../../../rust/crates/storage-encoding/src/id/place.rs"]
mod place;
#[path = "../../../rust/crates/storage-encoding/src/id/placement_class.rs"]
mod placement_class;

pub mod id {
    pub use crate::iid::Iid;
    pub use crate::placement_class::PlacementClass;
}

mod laws;

fn main() {}
