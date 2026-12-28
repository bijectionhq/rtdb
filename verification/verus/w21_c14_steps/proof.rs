#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/storage-encoding/src/logical/time_unit.rs"]
mod time_unit;
#[path = "../../../rust/crates/storage-encoding/src/logical/logical_step.rs"]
mod logical_step;
#[path = "../../../rust/crates/storage-encoding/src/logical/scalar_type.rs"]
mod scalar_type;

mod logical {
    pub use crate::{logical_step::RunEndWidth, scalar_type::IntervalUnit, time_unit::TimeUnit};
}

#[path = "../../../rust/crates/storage-encoding/src/compat/type_edn_step.rs"]
mod type_edn_step;
#[path = "../../../rust/crates/cell-membership/src/membership/agent_step.rs"]
mod agent_step;
#[path = "../../../rust/crates/lang/src/like_step.rs"]
mod like_step;
#[path = "../../../rust/crates/cell/src/lifecycle/region_recovery/enrollment_step.rs"]
mod enrollment_step;
#[path = "../../../rust/crates/geometry/src/predicates/evaluation_step.rs"]
mod evaluation_step;

mod laws;

fn main() {}
