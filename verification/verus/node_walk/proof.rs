#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;

#[path = "../../../rust/crates/plan/src/node_walk.rs"]
pub mod node_walk;

#[path = "../../../rust/crates/plan/src/relation/relation_node.rs"]
pub mod relation_node;

mod relation {
    pub use crate::relation_node;
}

#[path = "../../../rust/crates/plan/src/rules_step.rs"]
mod rules_step;
#[path = "../../../rust/crates/plan/src/rewrite/edges.rs"]
mod edges;

extern crate self as rtdb_value;

#[path = "../../../rust/crates/storage-encoding/src/logical/time_unit.rs"]
pub mod time_unit;
#[path = "../../../rust/crates/storage-encoding/src/logical/scalar_type.rs"]
pub mod scalar_type;
pub mod logical {
    pub use crate::{scalar_type::ScalarType, time_unit::TimeUnit};
}

#[path = "../../../rust/crates/plan/src/physical_step.rs"]
mod physical_step;
#[path = "../../../rust/crates/plan/src/physical/projection_step.rs"]
mod projection_step;

fn main() {}
