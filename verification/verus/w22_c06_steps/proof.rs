#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;
extern crate self as rtdb_typed_model;
extern crate self as rtdb_bounds;

#[path = "../../../rust/crates/storage-encoding/src/algebra/fold.rs"]
pub mod algebra_fold;
pub mod algebra { pub use crate::algebra_fold as fold; }
#[path = "../../../rust/crates/storage-encoding/src/tally.rs"]
pub mod tally;

#[path = "../../../rust/crates/bounds/src/bound/exposure.rs"]
mod exposure;
#[path = "../../../rust/crates/bounds/src/bound/pool.rs"]
mod pool;
#[path = "../../../rust/crates/bounds/src/bound/account.rs"]
mod account;
pub mod bound { pub mod ledger { pub use crate::account::BlockRow; } }
#[path = "../../../rust/crates/query/src/judge/bounds/moved.rs"]
mod moved;

#[path = "../../../rust/crates/submit/src/submit/envelope_step.rs"]
mod envelope_step;
#[path = "../../../rust/crates/deploy-config/src/process_step.rs"]
mod process_step;
#[path = "../../../rust/crates/deploy-config/src/secret_step.rs"]
mod secret_step;
#[path = "../../../rust/crates/geometry/src/float.rs"]
mod float;
#[path = "../../../rust/crates/geometry/src/trajectory_step.rs"]
mod trajectory_step;
#[path = "../../../rust/crates/identity/src/network_caps/cell_step.rs"]
mod cell_step;
#[path = "../../../rust/crates/writer/src/pipeline/fork/boundary_step.rs"]
mod boundary_step;

mod laws;

fn main() {}
