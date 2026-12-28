#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/cell/src/lifecycle/acts/on_writer_step.rs"]
mod on_writer_step;

#[path = "../../../rust/crates/tx/src/transact/adapter_resolve/expiry_step.rs"]
mod expiry_step;
#[path = "../../../rust/crates/geometry/src/float.rs"]
mod float;
#[path = "../../../rust/crates/geometry/src/cells/id.rs"]
pub mod cell_id;
pub use cell_id::*;
#[path = "../../../rust/crates/geometry/src/cells/cover.rs"]
pub mod cell_cover;
pub mod cells { pub use crate::cell_cover::*; pub use crate::cell_id::*; }
#[path = "../../../rust/crates/geometry/src/spatial_key.rs"]
mod spatial_key;
#[path = "../../../rust/crates/geometry/src/predicates/predicates_step.rs"]
mod predicates;
#[path = "../../../rust/crates/geometry/src/spatial_index/sought.rs"]
mod spatial_sought;
#[path = "../../../rust/crates/typed-model/src/query/staged/admission.rs"]
mod staged_admission;
#[path = "../../../rust/crates/deploy/src/providers/keepers_step.rs"]
mod keepers_step;

mod laws;

fn main() {}
