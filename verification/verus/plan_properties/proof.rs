#![feature(proc_macro_hygiene)]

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

fn main() {}
