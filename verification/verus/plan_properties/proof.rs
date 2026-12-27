#![feature(proc_macro_hygiene)]

/// Why an exact answer was served. `properties.rs` carries the reason and never reads it.
pub mod read {
    use vstd::prelude::*;

    verus! {
    #[derive(Clone, Copy)]
    pub struct ExactFallback(pub u64);
    }
}

#[path = "../../../rust/crates/typed/src/algebra/properties.rs"]
pub mod properties;

#[path = "../../../rust/crates/typed/src/algebra/evidence.rs"]
pub mod evidence;

/// The names that `planning` takes from `algebra`.
pub mod algebra {
    pub use crate::properties::{AccessPredicate, Properties, ValidTime};
}

#[path = "../../../rust/crates/typed/src/planning/scope_admitted.rs"]
pub mod scope_admitted;

#[path = "../../../rust/crates/typed/src/planning/checked.rs"]
pub mod checked;

fn main() {}
