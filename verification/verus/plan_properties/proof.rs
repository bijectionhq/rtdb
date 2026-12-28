#![feature(proc_macro_hygiene)]

extern crate self as rtdb_typed_plan;

#[path = "../../../rust/crates/typed-plan/src/algebra/properties.rs"]
pub mod properties;

/// The names that `planning` takes from `algebra`.
pub mod algebra {
    pub use crate::properties::{AccessPredicate, Properties, ValidTime};
    pub(crate) use crate::properties;
    pub(crate) use crate::properties::Approximation;
    pub(crate) use crate::properties::CompositionRefusal;
    pub(crate) use crate::properties::Continuation;
    pub(crate) use crate::properties::FastPathRefusal;
    pub(crate) use crate::properties::Maintenance;
    pub(crate) use crate::properties::Multiplicity;
    pub(crate) use crate::properties::ScopedMaintenanceObligations;
}

#[path = "../../../rust/crates/typed-plan/src/planning/scope_admitted.rs"]
pub mod scope_admitted;

#[path = "../../../rust/crates/typed-plan/src/planning/checked.rs"]
pub mod checked;

#[path = "../../../rust/crates/typed-plan/src/planning/planning_step.rs"]
pub mod planning_step;

pub use properties::ExactFallback;
/// The names that the planner of sections takes from `planning`.
pub mod planning {
    pub use crate::planning_step::PhysicalStrategy;
    pub use crate::scope_admitted::{RejectionReason, SelectionBasis};
}

#[path = "../../../rust/crates/plan/src/section_access.rs"]
pub mod section_access;

fn main() {}
