#![feature(proc_macro_hygiene)]

extern crate self as rtdb_typed_model;

/// Why an exact answer was served. `properties.rs` carries the reason and never reads it.
pub mod read {
    use vstd::prelude::*;

    verus! {
    #[derive(Clone, Copy)]
    pub struct ExactFallback(pub u64);
    }
}

#[path = "../../../rust/crates/typed-model/src/algebra/properties.rs"]
pub mod properties;

#[path = "../../../rust/crates/typed-model/src/operators/algebra/evidence.rs"]
pub mod evidence;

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

#[path = "../../../rust/crates/typed-model/src/planning/scope_admitted.rs"]
pub mod scope_admitted;

#[path = "../../../rust/crates/typed-model/src/planning/checked.rs"]
pub mod checked;

fn main() {}
