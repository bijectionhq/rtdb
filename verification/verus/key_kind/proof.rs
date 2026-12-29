#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;
extern crate self as rtdb_plan;

extern crate self as rtdb_storage_encoding;

#[path = "../../../rust/crates/plan/src/node_walk.rs"]
pub mod node_walk;
#[path = "../../../rust/crates/plan/src/relation/relation_node.rs"]
pub mod relation_node;
mod relation { pub use crate::relation_node; }
#[path = "../../../rust/crates/plan/src/physical_step.rs"]
mod physical_step;
#[path = "../../../rust/crates/plan/src/physical/projection_step.rs"]
mod projection_step;
pub use projection_step::WindowKeyLayout;

#[path = "../../../rust/crates/query-operators/src/flat_keys/binding.rs"]
pub mod binding;

#[path = "../../../rust/crates/storage-encoding/src/logical/time_unit.rs"]
pub mod time_unit;

#[path = "../../../rust/crates/storage-encoding/src/logical/scalar_type.rs"]
pub mod scalar_type;

pub mod logical {
    pub use crate::{scalar_type::{IntervalUnit, ScalarType}, time_unit::TimeUnit};
}

#[path = "../../../rust/crates/storage-encoding/src/extension/extension_type.rs"]
pub mod extension_type;

pub mod extension { pub use crate::extension_type::ExtensionType; }

#[path = "../../../rust/crates/storage-encoding/src/decimal_storage.rs"]
pub mod decimal_storage;

#[path = "../../../rust/crates/storage-encoding/src/column_type.rs"]
pub mod column_type;

#[path = "../../../rust/crates/storage-encoding/src/logical/scalar_table.rs"]
pub mod scalar_table;

#[path = "../../../rust/crates/query-operators/src/key_kind.rs"]
pub mod key_kind;

mod laws;

#[path = "../../../rust/crates/query-operators/src/sort/kind.rs"]
mod sort_kind;

#[path = "../../../rust/crates/query-operators/src/window/order/layout_step.rs"]
mod layout_step;

fn main() {}
