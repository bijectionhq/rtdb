#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

pub mod algebra {
    pub use crate::join;
}
#[path = "../../../rust/crates/storage-encoding/src/algebra/join.rs"]
pub mod join;

#[path = "../../../rust/crates/erase-ledger/src/retirement/record.rs"]
mod record;
#[path = "../../../rust/crates/erase-ledger/src/retirement/window.rs"]
mod window;
#[path = "../../../rust/crates/erase-ledger/src/retirement/head_step.rs"]
mod head_step;

#[path = "../../../rust/crates/unit-store/src/lineage/membership.rs"]
mod membership;
#[path = "../../../rust/crates/unit-store/src/lineage/beside_loss.rs"]
mod beside_loss;
#[path = "../../../rust/crates/cell/src/lifecycle/seats/fork_admission.rs"]
mod fork_admission;

mod laws;

fn main() {}
