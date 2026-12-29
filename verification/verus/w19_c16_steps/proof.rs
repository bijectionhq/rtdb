#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
#[path = "../../../rust/crates/storage-encoding/src/algebra/join.rs"]
mod join;
pub mod algebra {
    pub(crate) use crate::join;
}
#[path = "../../../rust/crates/unit-store/src/lineage/fork_fence/drain_step.rs"]
mod drain_step;
#[path = "../../../rust/crates/geometry/src/offset_step.rs"]
mod offset_step;
#[path = "../../../rust/crates/plan/src/access_step.rs"]
mod access_step;
#[path = "../../../rust/crates/plan/src/binary_op.rs"]
mod binary_op;
#[path = "../../../rust/crates/plan/src/number_bound.rs"]
mod number_bound;
#[path = "../../../rust/crates/plan/src/physical_step.rs"]
mod physical_step;
#[path = "../../../rust/crates/plan/src/sorted_prefix.rs"]
mod sorted_prefix;
#[path = "../../../rust/crates/gc/src/owed_erase_step.rs"]
mod owed_erase_step;
#[path = "../../../rust/crates/index-section/src/derive_step.rs"]
mod derive_step;
#[path = "../../../rust/crates/writer/src/runtime_step.rs"]
mod runtime_step;
mod laws;

fn main() {}
